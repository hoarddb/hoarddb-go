// Copyright 2026 Boeger IT Sh.p.k
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ring

import (
	"context"
	"sync"
	"testing"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"
)

// noticeLog collects what Options.OnRetry is told.
type noticeLog struct {
	lock    sync.Mutex
	notices []RetryNotice
}

func (log *noticeLog) record(notice RetryNotice) {
	log.lock.Lock()
	defer log.lock.Unlock()
	log.notices = append(log.notices, notice)
}

func (log *noticeLog) all() []RetryNotice {
	log.lock.Lock()
	defer log.lock.Unlock()
	return append([]RetryNotice(nil), log.notices...)
}

// TestARepeatedAdminCallTellsTheCallerWhatItWaitsFor: a call refused NO_QUORUM is sent again
// without a sound, so a front end that prints nothing looks hung for up to the request timeout.
// OnRetry is called once after the first refusal, with the code and the limit.
func TestARepeatedAdminCallTellsTheCallerWhatItWaitsFor(t *testing.T) {
	var log noticeLog
	node := startRefusingServer(t, ringwire.CodeNoQuorum, 3)
	client := node.dial(t, func(opts *Options) {
		opts.RequestTimeout = 20 * time.Second
		opts.OnRetry = log.record
	})
	// No deadline on the context, so Options.RequestTimeout is the limit.
	if _, err := client.ShowDatabases(context.Background(), PageRequest{}); err != nil {
		t.Fatalf("refused three times and then answered, the call failed: %v", err)
	}
	notices := log.all()
	if len(notices) != 1 {
		t.Fatalf("OnRetry was called %d times for three quick refusals, want once", len(notices))
	}
	if got := notices[0]; got.Code != ringwire.CodeNoQuorum || got.Attempt != 1 || got.Limit > 20*time.Second || got.Limit < 19*time.Second {
		t.Fatalf("the notice is %+v, want NO_QUORUM, attempt 1 and a limit of about 20 s", got)
	}
}

// TestARepeatedKeyedCallTellsTheCallerWhatItWaitsFor: the same for a lone keyed call, whose
// waits were silent before.
func TestARepeatedKeyedCallTellsTheCallerWhatItWaitsFor(t *testing.T) {
	var log noticeLog
	scene := newRouteSceneWith(t, func(_ *routeScene, opts *Options) { opts.OnRetry = log.record })
	scene.client.retryWait = func(int) time.Duration { return 0 }
	scene.refuseKeyed("node-c", ringwire.CodeLeaseLapsed, 2)
	if _, err := scene.bucket("app").Get(testContext(t), scene.keysOwnedBy("app", "node-c", 1)[0]); err != nil {
		t.Fatal(err)
	}
	notices := log.all()
	if len(notices) != 1 || notices[0].Code != ringwire.CodeLeaseLapsed || notices[0].Attempt != 1 {
		t.Fatalf("the notices are %+v, want one LEASE_LAPSED notice at attempt 1", notices)
	}
}

// TestAWriteSentAgainOnceTellsTheCallerOnce: a push is sent again once; the second refusal is
// returned, and nothing is being waited for any more, so there is no second notice.
func TestAWriteSentAgainOnceTellsTheCallerOnce(t *testing.T) {
	var log noticeLog
	scene := newRouteSceneWith(t, func(_ *routeScene, opts *Options) { opts.OnRetry = log.record })
	scene.client.retryWait = func(int) time.Duration { return 0 }
	scene.refuseKeyed("node-c", ringwire.CodeNoQuorum, 5)
	_, err := scene.bucket("app").Push(testContext(t), scene.keysOwnedBy("app", "node-c", 1)[0], "Purchases", Doc{"title": "book"})
	wantRefusal(t, err, ringwire.CodeNoQuorum)
	if notices := log.all(); len(notices) != 1 {
		t.Fatalf("OnRetry was called %d times for a push that was sent again once, want 1", len(notices))
	}
}

// TestNoNoticeWhenNothingIsSentAgain: another refusal, and any refusal under NoResend, are
// returned at once, and a notice that says "retrying" would be false.
func TestNoNoticeWhenNothingIsSentAgain(t *testing.T) {
	var log noticeLog
	node := startRefusingServer(t, ringwire.CodeNotFound, 100)
	client := node.dial(t, func(opts *Options) { opts.OnRetry = log.record })
	_, _ = client.ShowDatabases(testContext(t), PageRequest{})
	other := startRefusingServer(t, ringwire.CodeNoQuorum, 100)
	noResend := other.dial(t, func(opts *Options) { opts.OnRetry, opts.NoResend = log.record, true })
	_, _ = noResend.ShowDatabases(testContext(t), PageRequest{})
	if notices := log.all(); len(notices) != 0 {
		t.Fatalf("OnRetry was called with %+v, want no call", notices)
	}
}

// TestTheNoticesComeAtMostEveryInterval: while the refusals go on, the second notice waits for
// the interval, however many sends were refused in between.
func TestTheNoticesComeAtMostEveryInterval(t *testing.T) {
	var log noticeLog
	notifier := newRetryNotifier(log.record, 40*time.Millisecond, time.Hour)
	refusal := &Error{Code: ringwire.CodeNoQuorum, Message: refusalText}
	for resend := range 30 {
		notifier.refused(context.Background(), resend, refusal, 0)
		time.Sleep(5 * time.Millisecond)
	}
	got := log.all()
	if len(got) < 2 || len(got) > 6 {
		t.Fatalf("%d notices over about 150 ms at a 40 ms interval, want between 2 and 6", len(got))
	}
	for i, notice := range got {
		if i > 0 && notice.Attempt <= got[i-1].Attempt {
			t.Fatalf("the attempts went %+v, want them to count up", got)
		}
	}
	if got[0].Attempt != 1 {
		t.Fatalf("the first notice is attempt %d, want 1", got[0].Attempt)
	}
}

// TestNoNoticeForARefusalAtTheDeadline: a notice says the call is waiting to send again. When the
// next wait would end past the call's deadline, nothing follows it but the refusal, so none is
// given.
func TestNoNoticeForARefusalAtTheDeadline(t *testing.T) {
	const wait = 10 * time.Second
	t.Run("admin", func(t *testing.T) {
		var log noticeLog
		node := startRefusingServer(t, ringwire.CodeNoQuorum, 1_000_000)
		client := node.dial(t, func(opts *Options) { opts.OnRetry = log.record })
		client.retryWait = func(int) time.Duration { return wait }
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		_, err := client.ShowDatabases(ctx, PageRequest{})
		wantNodeRefusal(t, err, ringwire.CodeNoQuorum)
		if notices := log.all(); len(notices) != 0 {
			t.Fatalf("OnRetry was called with %+v for a wait of %v inside a 300 ms deadline, want no call", notices, wait)
		}
	})
	t.Run("keyed", func(t *testing.T) {
		var log noticeLog
		scene := newRouteSceneWith(t, func(_ *routeScene, opts *Options) { opts.OnRetry = log.record })
		scene.client.retryWait = func(int) time.Duration { return wait }
		scene.refuseKeyed("node-c", ringwire.CodeNoQuorum, -1)
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		_, err := scene.bucket("app").Get(ctx, scene.keysOwnedBy("app", "node-c", 1)[0])
		wantRefusal(t, err, ringwire.CodeNoQuorum)
		if notices := log.all(); len(notices) != 0 {
			t.Fatalf("OnRetry was called with %+v for a wait of %v inside a 300 ms deadline, want no call", notices, wait)
		}
	})
}
