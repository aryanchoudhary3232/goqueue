package goqueue

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestExponentialBackoffNoJitter(t *testing.T) {
	b := ExponentialBackoff(time.Second, 10*time.Second, 0)
	cases := map[int]time.Duration{
		0:    time.Second, // treated as attempt 1
		1:    time.Second,
		2:    2 * time.Second,
		3:    4 * time.Second,
		4:    8 * time.Second,
		5:    10 * time.Second, // capped
		1000: 10 * time.Second,
	}
	for attempt, want := range cases {
		if got := b(attempt); got != want {
			t.Errorf("attempt %d: got %s, want %s", attempt, got, want)
		}
	}
}

func TestExponentialBackoffJitterBounds(t *testing.T) {
	b := ExponentialBackoff(time.Second, time.Hour, 0.2)
	for attempt := 1; attempt <= 8; attempt++ {
		base := time.Duration(1<<(attempt-1)) * time.Second
		lo, hi := time.Duration(float64(base)*0.8), time.Duration(float64(base)*1.2)
		for i := 0; i < 200; i++ {
			if got := b(attempt); got < lo || got > hi {
				t.Fatalf("attempt %d: %s outside [%s, %s]", attempt, got, lo, hi)
			}
		}
	}
}

func TestPermanent(t *testing.T) {
	base := errors.New("bad payload")
	err := fmt.Errorf("handler: %w", Permanent(base))
	if !IsPermanent(err) {
		t.Fatal("wrapped permanent error not detected")
	}
	if !errors.Is(err, base) {
		t.Fatal("Permanent must keep the original error in the chain")
	}
	if IsPermanent(base) {
		t.Fatal("plain error reported as permanent")
	}
	if Permanent(nil) != nil {
		t.Fatal("Permanent(nil) must be nil")
	}
}

func TestBuildEnqueueOptionsValidation(t *testing.T) {
	if _, err := buildEnqueueOptions([]EnqueueOption{WithQueue("  ")}); err == nil {
		t.Error("empty queue accepted")
	}
	if _, err := buildEnqueueOptions([]EnqueueOption{WithMaxAttempts(0)}); err == nil {
		t.Error("max attempts 0 accepted")
	}
	o, err := buildEnqueueOptions(nil)
	if err != nil || o.queue != DefaultQueue || o.maxAttempts != 5 {
		t.Errorf("defaults wrong: %+v %v", o, err)
	}
}

func TestMarshalPayload(t *testing.T) {
	if b, _ := marshalPayload(nil); string(b) != "{}" {
		t.Errorf("nil payload: %s", b)
	}
	if _, err := marshalPayload([]byte("{not json")); err == nil {
		t.Error("invalid raw JSON accepted")
	}
	b, err := marshalPayload(map[string]int{"n": 1})
	if err != nil || string(b) != `{"n":1}` {
		t.Errorf("struct payload: %s %v", b, err)
	}
}
