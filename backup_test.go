package main

import (
	"os"
	"testing"
	"time"
)

func TestFirstBackupCountsFromTheLastOne(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.Mkdir("db", 0o755); err != nil {
		t.Fatal(err)
	}
	const day = 24 * time.Hour
	// A new server must not replace the backup it's going to be restored from.
	if got := untilFirstBackup(day); got != day {
		t.Errorf("without a last backup, the first one is in %v", got)
	}
	if err := os.WriteFile(lastBackupFile, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for age, want := range map[time.Duration]time.Duration{
		3 * day: 5 * time.Minute, 6 * time.Hour: 18 * time.Hour, -3 * day: day,
	} {
		last := time.Now().Add(-age)
		if err := os.Chtimes(lastBackupFile, last, last); err != nil {
			t.Fatal(err)
		}
		if got := untilFirstBackup(day); (got - want).Abs() > time.Minute {
			t.Errorf("%v after the last backup, the next one is in %v, want %v", age, got, want)
		}
	}
}
