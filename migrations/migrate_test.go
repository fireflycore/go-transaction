package migrations_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/fireflycore/go-transaction/migrations"
)

func TestParticipantMigrationsMetadata(t *testing.T) {
	list, err := migrations.Migrations()
	if err != nil {
		t.Fatalf("Migrations() failed: %v", err)
	}
	if len(list) != 1 || list[0].Version != 1 {
		t.Fatalf("expected single participant baseline migration v1, got %+v", list)
	}
	if !strings.Contains(list[0].SQL, "CREATE TABLE sys_tx_participant_branch") {
		t.Fatal("baseline missing sys_tx_participant_branch")
	}
	for _, forbidden := range []string{"sys_saga_", "dtm_transaction"} {
		if strings.Contains(list[0].SQL, forbidden) {
			t.Fatalf("participant baseline must not contain coordinator or legacy saga table %q", forbidden)
		}
	}
	if _, err := migrations.Apply(context.Background(), nil); !errors.Is(err, migrations.ErrNilDB) {
		t.Fatalf("Apply(nil) expected ErrNilDB, got %v", err)
	}
	if err := migrations.VerifyApplied(context.Background(), nil); !errors.Is(err, migrations.ErrNilDB) {
		t.Fatalf("VerifyApplied(nil) expected ErrNilDB, got %v", err)
	}
}
