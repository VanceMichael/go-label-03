package report

import (
	"context"
	"fmt"
	"time"

	"go-base/internal/store"
)

type snapshotMetric struct {
	name  string
	query string
	args  []any
	dest  any
}

type snapshotCollector struct {
	database *store.Database
}

func (collector snapshotCollector) collect(ctx context.Context, tenant string, now time.Time, result *Operations) error {
	if collector.database == nil || collector.database.Pool == nil {
		return fmt.Errorf("operations snapshot database is required")
	}
	for _, metric := range snapshotMetrics(tenant, now, result) {
		if err := collector.database.Pool.QueryRow(ctx, metric.query, metric.args...).Scan(metric.dest); err != nil {
			return fmt.Errorf("collect operations metric %s: %w", metric.name, err)
		}
	}
	return nil
}

func snapshotMetrics(tenant string, now time.Time, result *Operations) []snapshotMetric {
	return []snapshotMetric{
		{
			name:  "active_groups",
			query: `SELECT count(*) FROM animal_groups WHERE tenant_id=$1 AND status='active'`,
			args:  []any{tenant}, dest: &result.ActiveGroups,
		},
		{
			name:  "scheduled_plans",
			query: `SELECT count(*) FROM feed_plans WHERE tenant_id=$1 AND status='scheduled'`,
			args:  []any{tenant}, dest: &result.ScheduledPlans,
		},
		{
			name:  "completed_plans",
			query: `SELECT count(*) FROM feed_plans WHERE tenant_id=$1 AND status='completed'`,
			args:  []any{tenant}, dest: &result.CompletedPlans,
		},
		{
			name:  "available_feed",
			query: `SELECT COALESCE(sum(available_kg),0) FROM feed_inventory WHERE tenant_id=$1`,
			args:  []any{tenant}, dest: &result.FeedAvailableKg,
		},
		{
			name:  "reserved_feed",
			query: `SELECT COALESCE(sum(reserved_kg),0) FROM feed_inventory WHERE tenant_id=$1`,
			args:  []any{tenant}, dest: &result.FeedReservedKg,
		},
		{
			name:  "collected_manure",
			query: `SELECT COALESCE(sum(weight_kg),0) FROM manure_batches WHERE tenant_id=$1 AND status IN ('collected','inspected','composting')`,
			args:  []any{tenant}, dest: &result.CollectedManureKg,
		},
		{
			name:  "approved_compost",
			query: `SELECT COALESCE(sum(output_kg),0) FROM compost_lots WHERE tenant_id=$1 AND status='approved'`,
			args:  []any{tenant}, dest: &result.ApprovedCompostKg,
		},
		{
			name:  "pending_jobs",
			query: `SELECT count(*) FROM outbox_jobs WHERE tenant_id=$1 AND status IN ('pending','retry','running')`,
			args:  []any{tenant}, dest: &result.PendingJobs,
		},
		{
			name:  "dead_jobs",
			query: `SELECT count(*) FROM outbox_jobs WHERE tenant_id=$1 AND status='dead'`,
			args:  []any{tenant}, dest: &result.DeadJobs,
		},
		{
			name:  "active_sessions",
			query: `SELECT count(*) FROM sessions WHERE tenant_id=$1 AND revoked_at IS NULL AND expires_at>$2`,
			args:  []any{tenant, now}, dest: &result.ActiveSessions,
		},
	}
}
