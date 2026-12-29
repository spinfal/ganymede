package tasks

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"
	"github.com/zibbp/ganymede/ent"
	"github.com/zibbp/ganymede/internal/config"
	"github.com/zibbp/ganymede/internal/database"
	"github.com/zibbp/ganymede/internal/platform"
	tasks_shared "github.com/zibbp/ganymede/internal/tasks/shared"
	"github.com/zibbp/ganymede/internal/utils"
	"github.com/zibbp/ganymede/tests/pgtest"
)

type recordedJob struct {
	args river.JobArgs
	opts *river.InsertOpts
}

type recordingEnqueuer struct {
	mu   sync.Mutex
	jobs []recordedJob
}

func (*recordingEnqueuer) Insert(context.Context, river.JobArgs, *river.InsertOpts) (*rivertype.JobInsertResult, error) {
	return nil, errors.New("nontransactional insertion")
}

func (e *recordingEnqueuer) InsertTx(_ context.Context, _ *sql.Tx, args river.JobArgs, opts *river.InsertOpts) (*rivertype.JobInsertResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.jobs = append(e.jobs, recordedJob{args: args, opts: opts})
	return &rivertype.JobInsertResult{}, nil
}

func (e *recordingEnqueuer) take() []recordedJob {
	e.mu.Lock()
	defer e.mu.Unlock()
	jobs := e.jobs
	e.jobs = nil
	return jobs
}

type thumbnailPlatform struct {
	platform.Platform
	url     string
	liveErr error
}

func (p thumbnailPlatform) GetClip(context.Context, string) (*platform.ClipInfo, error) {
	return &platform.ClipInfo{ThumbnailURL: p.url}, nil
}

func (p thumbnailPlatform) GetLiveStream(context.Context, string) (*platform.LiveStreamInfo, error) {
	if p.liveErr != nil {
		return nil, p.liveErr
	}
	return &platform.LiveStreamInfo{ThumbnailURL: p.url}, nil
}

type thumbnailFixture struct {
	ctx      context.Context
	client   *ent.Client
	enqueuer *recordingEnqueuer
	tempDir  string
	videos   string
	channel  *ent.Channel
}

func newThumbnailFixture(t *testing.T, provider platform.Platform) *thumbnailFixture {
	t.Helper()
	t.Setenv("CONFIG_DIR", t.TempDir())
	t.Setenv("DEBUG", "false")
	t.Setenv("TWITCH_CLIENT_ID", "test")
	t.Setenv("TWITCH_CLIENT_SECRET", "test")
	videos, tempDir := t.TempDir(), t.TempDir()
	t.Setenv("VIDEOS_DIR", videos)
	t.Setenv("TEMP_DIR", tempDir)
	_, err := config.Init()
	require.NoError(t, err)

	db := pgtest.Open(t)
	client := ent.NewClient(ent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	store := &database.Database{SQLDB: db, Client: client}
	enqueuer := &recordingEnqueuer{}
	ctx := context.WithValue(t.Context(), tasks_shared.StoreKey, store)
	ctx = context.WithValue(ctx, tasks_shared.EnqueuerKey, enqueuer)
	ctx = context.WithValue(ctx, tasks_shared.PlatformTwitchKey, provider)
	require.NoError(t, client.Schema.Create(ctx))
	channel := client.Channel.Create().SetName("test").SetDisplayName("Test").SetImagePath("").SaveX(ctx)
	return &thumbnailFixture{ctx: ctx, client: client, enqueuer: enqueuer, tempDir: tempDir, videos: videos, channel: channel}
}

func (f *thumbnailFixture) archive(t *testing.T, live bool) (*ent.Queue, *ent.Vod) {
	t.Helper()
	dir := filepath.Join(f.videos, "test", t.Name())
	require.NoError(t, os.MkdirAll(dir, 0o755))
	videoType := utils.Clip
	if live {
		videoType = utils.Live
	}
	v := f.client.Vod.Create().SetChannel(f.channel).SetExtID(t.Name()).SetTitle("t").SetType(videoType).
		SetThumbnailPath(filepath.Join(dir, "thumbnail.jpg")).SetWebThumbnailPath(filepath.Join(dir, "web_thumbnail.jpg")).
		SetVideoPath(filepath.Join(dir, "video.mp4")).SetStatus(utils.ArchiveQueued).SaveX(f.ctx)
	q := f.client.Queue.Create().SetVod(v).SetLiveArchive(live).SetArchiveChat(false).SetRenderChat(false).SaveX(f.ctx)
	return q, v
}

func runThumbnail(ctx context.Context, q *ent.Queue, cont bool) error {
	return DownloadTumbnailsWorker{}.Work(ctx, &river.Job[DownloadThumbnailArgs]{
		JobRow: &rivertype.JobRow{ID: 1, Attempt: 1, MaxAttempts: 5},
		Args:   DownloadThumbnailArgs{Continue: cont, Input: ArchiveVideoInput{QueueId: q.ID}},
	})
}

func cdn(t *testing.T, status int) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte("\xff\xd8\xff thumbnail"))
	}))
	t.Cleanup(srv.Close)
	return srv.URL + "/thumb.jpg"
}

func TestChainedThumbnailHandsOffCapture(t *testing.T) {
	for _, live := range []bool{false, true} {
		t.Run(fmt.Sprintf("live=%t", live), func(t *testing.T) {
			// No platform in the context: the handoff must not depend on one.
			f := newThumbnailFixture(t, nil)
			q, v := f.archive(t, live)

			require.NoError(t, runThumbnail(f.ctx, q, true))
			require.Equal(t, utils.Pending, f.client.Queue.GetX(f.ctx, q.ID).TaskVodDownloadThumbnail)
			require.Equal(t, utils.ArchiveQueued, f.client.Vod.GetX(f.ctx, v.ID).Status)

			jobs := f.enqueuer.take()
			require.Len(t, jobs, 2)
			thumbnail, ok := jobs[0].args.(*DownloadThumbnailArgs)
			require.True(t, ok)
			require.False(t, thumbnail.Continue, "the rerun must not enqueue the capture again")
			capture := string(utils.TaskDownloadVideo)
			if live {
				capture = string(utils.TaskDownloadLiveVideo)
			}
			require.Equal(t, capture, jobs[1].args.Kind())
		})
	}
}

func TestDecoupledThumbnailRetriesOnItsOwn(t *testing.T) {
	f := newThumbnailFixture(t, thumbnailPlatform{url: cdn(t, http.StatusInternalServerError)})
	q, _ := f.archive(t, false)

	require.Error(t, runThumbnail(f.ctx, q, false))
	require.Empty(t, f.enqueuer.take())
	entries, err := os.ReadDir(f.tempDir)
	require.NoError(t, err)
	require.Empty(t, entries, "a failed download leaves no temp file")
}

func TestThumbnailStagesThroughTemp(t *testing.T) {
	f := newThumbnailFixture(t, thumbnailPlatform{url: cdn(t, http.StatusOK)})
	q, v := f.archive(t, false)

	require.NoError(t, runThumbnail(f.ctx, q, false))
	require.Equal(t, utils.Success, f.client.Queue.GetX(f.ctx, q.ID).TaskVodDownloadThumbnail)
	require.Empty(t, f.enqueuer.take())
	for _, path := range []string{v.ThumbnailPath, v.WebThumbnailPath} {
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, "\xff\xd8\xff thumbnail", string(data))
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o644), info.Mode().Perm())
		_, err = os.Stat(path + ".partial")
		require.True(t, os.IsNotExist(err))
	}
	entries, err := os.ReadDir(f.tempDir)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestEndedStreamThumbnailNeverDeletesArchive(t *testing.T) {
	noStream := platform.ErrorNoStreamsFound{}
	f := newThumbnailFixture(t, thumbnailPlatform{liveErr: noStream})
	cfg := config.Get()
	cfg.Experimental.BetterLiveStreamDetectionAndCleanup = true
	require.NoError(t, config.UpdateConfig(cfg))
	q, v := f.archive(t, true)
	f.client.Queue.UpdateOne(q).SetTaskVideoDownload(utils.Success).SetTaskVideoConvert(utils.Success).SetTaskVideoMove(utils.Success).ExecX(f.ctx)
	f.client.Vod.UpdateOne(v).SetStatus(utils.ArchiveFinalizing).ExecX(f.ctx)

	require.NoError(t, runThumbnail(f.ctx, q, false))
	require.Equal(t, utils.Failed, f.client.Queue.GetX(f.ctx, q.ID).TaskVodDownloadThumbnail)
	require.Equal(t, utils.ArchiveCompleted, f.client.Vod.GetX(f.ctx, v.ID).Status, "a missing thumbnail does not hold the archive")
}

func TestSaveInfoStartsThumbnailBesideCapture(t *testing.T) {
	f := newThumbnailFixture(t, thumbnailPlatform{url: cdn(t, http.StatusOK)})
	q, v := f.archive(t, false)
	f.client.Vod.UpdateOne(v).SetFolderName(t.Name()).SetFileName("clip").ExecX(f.ctx)

	require.NoError(t, SaveVideoInfoWorker{}.Work(f.ctx, &river.Job[SaveVideoInfoArgs]{
		JobRow: &rivertype.JobRow{ID: 1, Attempt: 1, MaxAttempts: 5},
		Args:   SaveVideoInfoArgs{Continue: true, Input: ArchiveVideoInput{QueueId: q.ID}},
	}))
	jobs := f.enqueuer.take()
	require.Len(t, jobs, 2)
	thumbnail, ok := jobs[0].args.(*DownloadThumbnailArgs)
	require.True(t, ok)
	require.False(t, thumbnail.Continue)
	require.Equal(t, string(utils.TaskDownloadVideo), jobs[1].args.Kind())
}
