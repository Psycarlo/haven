package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/barrydeen/haven/internal/cloud"
)

type fakeCloud struct {
	cloud.Provider
	last time.Time
	err  error
}

func (f fakeCloud) LastModified(context.Context, string, string) (time.Time, error) {
	return f.last, f.err
}

func TestFirstBackupCountsFromTheLastOne(t *testing.T) {
	previous := config.S3Config
	config.S3Config = &S3Config{}
	t.Cleanup(func() { config.S3Config = previous })

	const day = 24 * time.Hour
	for name, test := range map[string]struct {
		cloud fakeCloud
		want  time.Duration
	}{
		"no backup yet":   {fakeCloud{}, 5 * time.Minute},
		"overdue":         {fakeCloud{last: time.Now().Add(-3 * day)}, 5 * time.Minute},
		"6 hours ago":     {fakeCloud{last: time.Now().Add(-6 * time.Hour)}, 18 * time.Hour},
		"in the future":   {fakeCloud{last: time.Now().Add(3 * day)}, day},
		"can't be looked": {fakeCloud{err: errors.New("forbidden")}, day},
	} {
		got := untilFirstBackup(context.Background(), test.cloud, "haven_backup.zip", day)
		if (got - test.want).Abs() > time.Minute {
			t.Errorf("%s: the first backup is in %v, want %v", name, got, test.want)
		}
	}
}
