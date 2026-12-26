package quotasnapshot_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/seakee/cpa-manager-plus/apps/manager-server/internal/model"
	quotasnapshot "github.com/seakee/cpa-manager-plus/apps/manager-server/internal/repository/quotasnapshot"
	"github.com/seakee/cpa-manager-plus/apps/manager-server/internal/store"
)

func TestListCandidatesKeepsLatestEvidenceForEveryActiveWindow(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "usage.sqlite"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	const (
		windowCount = 251
		historySize = 8
	)
	scopeFingerprint := quotasnapshot.ScopeFingerprint("all", "", nil)
	writes := make([]model.AccountQuotaObservationWrite, 0, windowCount*historySize)
	for windowIndex := 0; windowIndex < windowCount; windowIndex++ {
		providerWindowID := fmt.Sprintf("window-%03d", windowIndex)
		for historyIndex := 0; historyIndex < historySize; historyIndex++ {
			observedAtMS := int64(windowIndex*100 + historyIndex + 1)
			observationHash := fmt.Sprintf("observation-%03d-%d", windowIndex, historyIndex)
			writes = append(writes, model.AccountQuotaObservationWrite{
				Observation: model.AccountQuotaObservation{
					ObservationHash:     observationHash,
					AccountKey:          "account-1",
					Provider:            "antigravity",
					Source:              "api_query",
					SourceObservationID: observationHash,
					InventoryScopeKey:   "antigravity:quota-windows",
					InventoryMode:       "partial",
					ObservedAtMS:        observedAtMS,
					WindowCount:         1,
					CreatedAtMS:         observedAtMS,
				},
				Snapshots: []model.AccountQuotaSnapshot{{
					AccountKey:          "account-1",
					Provider:            "antigravity",
					ProviderWindowID:    providerWindowID,
					WindowKind:          "model_quota",
					WindowMode:          "unknown",
					ModelScopeKind:      "all",
					ScopeFingerprint:    scopeFingerprint,
					ContentHash:         fmt.Sprintf("content-%03d-%d", windowIndex, historyIndex),
					InventoryScopeKey:   "antigravity:quota-windows",
					Source:              "api_query",
					SourceObservationID: observationHash,
					ObservedAtMS:        observedAtMS,
					BoundaryAccuracy:    "unknown",
					CreatedAtMS:         observedAtMS,
				}},
			})
		}
	}
	if err := st.QuotaSnapshots.InsertObservationWrites(context.Background(), writes); err != nil {
		t.Fatalf("insert quota evidence: %v", err)
	}

	candidates, err := st.QuotaSnapshots.ListCandidates(
		context.Background(),
		"account-1",
		"antigravity",
		2000,
	)
	if err != nil {
		t.Fatalf("list quota candidates: %v", err)
	}
	windows := make(map[string]struct{}, windowCount)
	for _, candidate := range candidates {
		windows[candidate.ProviderWindowID] = struct{}{}
	}
	if len(windows) != windowCount {
		t.Fatalf("candidate windows = %d, want %d", len(windows), windowCount)
	}
}

func TestClaudeProgressOnlySnapshotsRetainIndependentBoundaryEvidence(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "usage.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	const now = int64(1794538800000)
	start, end, duration := now-1000, now-1000+18000000, int64(18000)
	var writes []model.AccountQuotaObservationWrite
	for i := int64(0); i < 20; i++ {
		id := fmt.Sprintf("observation-%d", i)
		used := float64(i)
		snapshot := model.AccountQuotaSnapshot{AccountKey: "claude-account", Provider: "claude", ProviderWindowID: "five-hour", ScopeFingerprint: quotasnapshot.ScopeFingerprint("all", "", nil),
			InventoryScopeKey: "claude:quota-windows", ContentHash: id, WindowKind: "five_hour", WindowMode: "unknown", ModelScopeKind: "all",
			Source: "response_header", SourceObservationID: id, ObservedAtMS: now + i, CreatedAtMS: now + i, BoundaryAccuracy: "unknown", UsedPercent: &used, DurationSeconds: &duration}
		if i == 0 {
			snapshot.WindowMode, snapshot.BoundaryAccuracy, snapshot.CycleStartMS, snapshot.CycleEndMS = "fixed", "derived", &start, &end
		}
		writes = append(writes, model.AccountQuotaObservationWrite{Observation: model.AccountQuotaObservation{AccountKey: snapshot.AccountKey, Provider: snapshot.Provider,
			Source: snapshot.Source, SourceObservationID: id, ObservationHash: id, InventoryMode: "partial", InventoryScopeKey: snapshot.InventoryScopeKey,
			ObservedAtMS: snapshot.ObservedAtMS, CreatedAtMS: snapshot.ObservedAtMS, WindowCount: 1}, Snapshots: []model.AccountQuotaSnapshot{snapshot}})
	}
	if err := st.QuotaSnapshots.InsertObservationWrites(ctx, writes); err != nil {
		t.Fatal(err)
	}
	candidates, err := st.QuotaSnapshots.ListCandidates(ctx, "claude-account", "claude", 100)
	if err != nil {
		t.Fatal(err)
	}
	var boundary, progress model.AccountQuotaSnapshot
	for _, item := range candidates {
		if item.ObservedAtMS == now {
			boundary = item
		}
		if item.ObservedAtMS == now+19 {
			progress = item
		}
	}
	if boundary.CycleEndMS == nil || *boundary.CycleEndMS != end || boundary.CycleID == 0 || progress.CycleID != boundary.CycleID || progress.WindowMode != "unknown" || progress.CycleEndMS != nil || progress.CycleStartMS != nil || progress.UsedPercent == nil || *progress.UsedPercent != 19 {
		t.Fatalf("missing or conflated evidence: boundary=%+v progress=%+v", boundary, progress)
	}
}

func TestListCandidatesRanksBeforeReadingPayload(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "usage.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	db := st.SQLDB()
	db.SetMaxOpenConns(1)
	for i := range 10 {
		seedLegacySnapshot(t, db, "account", "codex", "weekly", "weekly", "api_query", fmt.Sprint(i), 1000)
	}
	// A virtual payload makes loading either discarded row fail. All timestamps
	// tie, so the eight highest IDs must win in descending order.
	if _, err := db.Exec(`alter table account_quota_snapshots rename column description to original_description`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`create temp view account_quota_snapshots as
		select s.*, case when source_observation_id in ('0', '1')
			then json_extract('invalid', '$') else 'payload-' || source_observation_id end as description
		from main.account_quota_snapshots s`); err != nil {
		t.Fatal(err)
	}
	rows, err := st.QuotaSnapshots.ListCandidates(context.Background(), "account", "codex", 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 8 {
		t.Fatalf("got %d candidates, want 8", len(rows))
	}
	for i, row := range rows {
		if want := fmt.Sprintf("payload-%d", 9-i); row.Description != want {
			t.Fatalf("candidate %d description = %q, want %q", i, row.Description, want)
		}
	}
}
