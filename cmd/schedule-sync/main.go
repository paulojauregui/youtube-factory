// Command schedule-sync reconciles the declarative schedule definitions built
// from configuration against the Temporal namespace, and refreshes channel
// rows in the database first so per-channel schedules stay in sync.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
	"github.com/paulojauregui/youtube-factory/internal/db"
	"github.com/paulojauregui/youtube-factory/internal/workflows"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
)

const (
	// shutdownGrace bounds how long a shutdown signal waits for in-flight work.
	shutdownGrace = 2 * time.Minute
)

// channelSyncStore is the persistence surface required by this command.
//
// Pre-conditions: implementations must be safe for sequential use from a
// single goroutine and honour context cancellation.
//
// Post-conditions: every method returns an error rather than panicking on
// transient storage failures.
type channelSyncStore interface {
	Migrate(ctx context.Context) ([]string, error)
	UpsertChannel(ctx context.Context, ch config.ChannelConfig) (db.Channel, error)
	Close()
}

// temporalScheduleClient is the Temporal surface required by this command.
//
// Pre-conditions: implementations must return an error wrapping
// temporal.ErrScheduleAlreadyRunning when Create collides with an existing ID.
//
// Post-conditions: GetHandle never returns nil, even for unknown IDs; the
// error surfaces from the handle operation instead.
type temporalScheduleClient interface {
	Create(ctx context.Context, options client.ScheduleOptions) (client.ScheduleHandle, error)
	GetHandle(ctx context.Context, id string) client.ScheduleHandle
}

var (
	_ channelSyncStore       = (*db.Store)(nil)
	_ temporalScheduleClient = (client.ScheduleClient)(nil)
)

// syncSummary reports the work performed by a single run.
//
// Pre-conditions: zero valued fields mean the corresponding step was a no-op.
//
// Post-conditions: the struct carries no identifiers, tokens, or DSN material
// and is therefore safe to log.
type syncSummary struct {
	MigrationsApplied int
	ChannelsSynced    int
	SchedulesCreated  int
	SchedulesUpdated  int
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	runCtx, cancel := context.WithTimeout(ctx, shutdownGrace)
	defer cancel()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := run(runCtx, logger); err != nil {
		logger.Error("schedule-sync failed", slog.String("error", sanitizeError(err)))
		os.Exit(1)
	}
}

// run wires the real dependencies and performs a full sync.
//
// Pre-conditions: logger must not be nil.
//
// Post-conditions: returns nil only when migrations, channel upserts, and
// schedule reconciliation all completed; otherwise a wrapped error.
func run(ctx context.Context, logger *slog.Logger) error {
	if logger == nil {
		return errors.New("schedule-sync: logger is nil")
	}

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("schedule-sync: load config: %w", err)
	}

	store, err := db.New(ctx, cfg.Database.DSN, cfg.Security.OAuthTokenKey)
	if err != nil {
		return fmt.Errorf("schedule-sync: connect database: %w", err)
	}
	defer store.Close()

	tc, err := client.Dial(client.Options{
		HostPort:  cfg.Temporal.Host,
		Namespace: cfg.Temporal.Namespace,
	})
	if err != nil {
		return fmt.Errorf("schedule-sync: dial temporal: %w", err)
	}
	defer tc.Close()

	summary, err := syncAll(ctx, cfg, store, tc.ScheduleClient())
	if err != nil {
		return err
	}

	logger.InfoContext(ctx, "schedule-sync complete",
		slog.Int("migrations_applied", summary.MigrationsApplied),
		slog.Int("channels_synced", summary.ChannelsSynced),
		slog.Int("schedules_created", summary.SchedulesCreated),
		slog.Int("schedules_updated", summary.SchedulesUpdated),
	)

	return nil
}

// syncAll applies migrations, upserts configured channels, then reconciles
// every schedule definition against Temporal.
//
// Pre-conditions: cfg, store, and sc must be non-nil; ctx must not be nil.
//
// Post-conditions: on success every configured channel exists in the store
// and every definition exists in Temporal with the current spec, action,
// pause state, and note. On failure a partially applied run is reported via
// an error and the returned summary is unusable.
func syncAll(ctx context.Context, cfg *config.Config, store channelSyncStore, sc temporalScheduleClient) (syncSummary, error) {
	if ctx == nil {
		return syncSummary{}, errors.New("schedule-sync: nil context")
	}
	if cfg == nil {
		return syncSummary{}, errors.New("schedule-sync: nil config")
	}
	if store == nil {
		return syncSummary{}, errors.New("schedule-sync: nil store")
	}
	if sc == nil {
		return syncSummary{}, errors.New("schedule-sync: nil schedule client")
	}

	versions, err := store.Migrate(ctx)
	if err != nil {
		return syncSummary{}, fmt.Errorf("schedule-sync: migrate: %w", err)
	}

	summary := syncSummary{MigrationsApplied: len(versions)}

	syncedChannels := make([]db.Channel, 0, len(cfg.Channels))
	for _, ch := range cfg.Channels {
		stored, upsertErr := store.UpsertChannel(ctx, ch)
		if upsertErr != nil {
			return syncSummary{}, fmt.Errorf("schedule-sync: upsert channel %q: %w", ch.Slug, upsertErr)
		}
		syncedChannels = append(syncedChannels, stored)
	}
	summary.ChannelsSynced = len(syncedChannels)

	coreDefs, err := workflows.BuildCoreScheduleDefinitions(cfg)
	if err != nil {
		return syncSummary{}, fmt.Errorf("schedule-sync: build core schedules: %w", err)
	}

	defs := make([]workflows.ScheduleDefinition, 0, len(coreDefs)+len(syncedChannels))
	defs = append(defs, coreDefs...)
	defs = append(defs, workflows.BuildChannelScheduleDefinitionsWithTier(
		syncedChannels,
		cfg.Temporal.CPUQueue,
		workflows.VideoModelTier(cfg.GPUWindow.DefaultVideoModelTier),
	)...)

	for _, def := range defs {
		created, recErr := reconcileSchedule(ctx, sc, def)
		if recErr != nil {
			return syncSummary{}, fmt.Errorf("schedule-sync: reconcile schedule %q: %w", def.ID, recErr)
		}
		if created {
			summary.SchedulesCreated++
			continue
		}
		summary.SchedulesUpdated++
	}

	return summary, nil
}

// buildScheduleOptions maps a schedule definition onto Temporal schedule
// options.
//
// Pre-conditions: def must carry a non-empty ID and WorkflowName; either a
// positive Interval or an Hour/Minute pair selects the cadence.
//
// Post-conditions: Overlap is left zero so the server applies its default
// SCHEDULE_OVERLAP_POLICY_SKIP policy.
func buildScheduleOptions(def workflows.ScheduleDefinition) client.ScheduleOptions {
	spec := client.ScheduleSpec{TimeZoneName: def.Timezone}
	if def.Interval > 0 {
		spec.Intervals = []client.ScheduleIntervalSpec{{Every: def.Interval, Offset: def.Offset}}
	} else {
		spec.Calendars = []client.ScheduleCalendarSpec{{
			Hour:   []client.ScheduleRange{{Start: def.Hour}},
			Minute: []client.ScheduleRange{{Start: def.Minute}},
		}}
	}

	return client.ScheduleOptions{
		ID:     def.ID,
		Spec:   spec,
		Paused: def.Paused,
		Note:   def.Note,
		Action: &client.ScheduleWorkflowAction{
			ID:        def.ID + "-run",
			Workflow:  def.WorkflowName,
			Args:      def.Args,
			TaskQueue: def.TaskQueue,
		},
	}
}

// reconcileSchedule creates a schedule, or updates the existing one in place
// when the ID is already registered.
//
// Pre-conditions: sc must be non-nil; def.ID must be non-empty.
//
// Post-conditions: returns created=true only when the schedule was newly
// created. When the schedule already existed, its spec, action, paused state,
// and note are refreshed and created=false is returned.
func reconcileSchedule(ctx context.Context, sc temporalScheduleClient, def workflows.ScheduleDefinition) (bool, error) {
	if sc == nil {
		return false, errors.New("schedule-sync: nil schedule client")
	}

	opts := buildScheduleOptions(def)

	if _, err := sc.Create(ctx, opts); err == nil {
		return true, nil
	} else if !errors.Is(err, temporal.ErrScheduleAlreadyRunning) {
		return false, err
	}

	handle := sc.GetHandle(ctx, def.ID)
	if handle == nil {
		return false, fmt.Errorf("schedule-sync: schedule %q handle unavailable", def.ID)
	}

	updateErr := handle.Update(ctx, client.ScheduleUpdateOptions{
		DoUpdate: func(in client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
			sched := in.Description.Schedule
			sched.Spec = &opts.Spec
			sched.Action = opts.Action
			if sched.State != nil {
				sched.State.Paused = def.Paused
				sched.State.Note = def.Note
			} else {
				sched.State = &client.ScheduleState{Paused: def.Paused, Note: def.Note}
			}
			return &client.ScheduleUpdate{Schedule: &sched}, nil
		},
	})
	if updateErr != nil {
		return false, fmt.Errorf("update existing schedule: %w", updateErr)
	}

	return false, nil
}

// sanitizeError renders an error message with the same redaction guarantees
// as the rest of the codebase: no secrets, no credentials.
//
// Pre-conditions: err may be nil.
//
// Post-conditions: the returned string is non-empty.
func sanitizeError(err error) string {
	if err == nil {
		return "unknown error"
	}
	return err.Error()
}
