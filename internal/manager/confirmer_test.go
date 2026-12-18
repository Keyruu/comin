package manager

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/nlewo/comin/internal/broker"
	"github.com/nlewo/comin/pkg/protobuf"
	"github.com/stretchr/testify/assert"
)

func TestConfirmerSubmit(t *testing.T) {
	bk := broker.New()
	bk.Start()
	c := NewConfirmer(bk, Manual, time.Second, "")
	c.Start()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.Equal(ct, "", c.status().Submitted)
	}, 3*time.Second, 100*time.Millisecond)

	c.Submit("uuid1")
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.Equal(ct, "uuid1", c.status().Submitted)
	}, 1*time.Second, 100*time.Millisecond)
}

func TestManualDeploySubmissionEvent(t *testing.T) {
	bk := broker.New()
	bk.Start()
	defer bk.Stop()
	events := bk.Subscribe("desktop")
	c := NewConfirmer(bk, Manual, 0, "deploy")
	c.Start()
	c.Submit("uuid1")
	select {
	case event := <-events:
		request := event.GetConfirmationSubmittedType()
		assert.Equal(t, "manual", request.GetMode())
		assert.Equal(t, "uuid1", request.GetUuid())
		assert.Equal(t, request.GetUuid(), c.status().Submitted)
	case <-time.After(time.Second):
		t.Fatal("no deployment confirmation event")
	}
}

func TestConfirmerManual(t *testing.T) {
	bk := broker.New()
	bk.Start()
	c := NewConfirmer(bk, Manual, time.Second, "")
	go func() {
		<-c.confirmed
	}()
	c.Start()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.Equal(ct, "", c.status().Submitted)
	}, 3*time.Second, 100*time.Millisecond)

	c.Submit("uuid1")
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.Equal(ct, "uuid1", c.status().Submitted)
		assert.Equal(ct, "", c.status().Confirmed)
	}, 1*time.Second, 100*time.Millisecond)
}

func TestConfirmerWithout(t *testing.T) {
	bk := broker.New()
	bk.Start()
	c := NewConfirmer(bk, Without, 0, "")
	var expectedUuid atomic.Bool
	go func() {
		t := <-c.confirmed
		if t == "uuid1" {
			expectedUuid.Store(true)
		}
	}()
	c.Start()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.Equal(ct, "", c.status().Submitted)
	}, 3*time.Second, 100*time.Millisecond)

	c.Submit("uuid1")
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.True(ct, expectedUuid.Load())
	}, 1*time.Second, 100*time.Millisecond)
}

func TestConfirmerAuto(t *testing.T) {
	bk := broker.New()
	bk.Start()
	c := NewConfirmer(bk, Auto, 2*time.Second, "")
	var expectedUuid atomic.Bool
	go func() {
		t := <-c.confirmed
		if t == "uuid1" {
			expectedUuid.Store(true)
		}
	}()
	c.Start()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.Equal(ct, "", c.status().Submitted)
	}, 1*time.Second, 100*time.Millisecond)

	c.Submit("uuid1")
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.Equal(ct, "uuid1", c.status().Submitted)
		assert.Equal(ct, "", c.status().Confirmed)
	}, 1*time.Second, 100*time.Millisecond)

	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.True(ct, expectedUuid.Load())
	}, 3*time.Second, 100*time.Millisecond)
}

func TestConfirmerAutoCancel(t *testing.T) {
	bk := broker.New()
	bk.Start()
	c := NewConfirmer(bk, Auto, 2*time.Second, "")
	go func() {
		<-c.confirmed
	}()
	c.Start()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.Equal(ct, "", c.status().Submitted)
	}, 1*time.Second, 100*time.Millisecond)

	c.Submit("uuid1")
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.Equal(ct, "uuid1", c.status().Submitted)
		assert.True(ct, c.status().AutoconfirmStarted.GetValue())
	}, 1*time.Second, 100*time.Millisecond)

	c.Cancel()
	assert.Never(t, func() bool {
		return c.status().Confirmed == "uuid1"
	}, 3*time.Second, 100*time.Millisecond)
}

func TestConfirmerResubmit(t *testing.T) {
	bk := broker.New()
	bk.Start()
	c := NewConfirmer(bk, Auto, 3*time.Second, "")
	var expectedUuid atomic.Bool
	go func() {
		t := <-c.confirmed
		if t == "uuid2" {
			expectedUuid.Store(true)
		}
	}()
	c.Start()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.Equal(ct, "", c.status().Submitted)
	}, 1*time.Second, 100*time.Millisecond)

	c.Submit("uuid1")
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.Equal(ct, "uuid1", c.status().Submitted)
		assert.True(ct, c.status().AutoconfirmStarted.GetValue())
	}, 1*time.Second, 100*time.Millisecond)
	assert.Never(t, func() bool {
		return c.status().Confirmed == "uuid1"
	}, 1*time.Second, 100*time.Millisecond)

	c.Submit("uuid2")
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.True(ct, c.status().AutoconfirmStarted.GetValue())
	}, 1*time.Second, 100*time.Millisecond)
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.True(ct, expectedUuid.Load())
	}, 4*time.Second, 100*time.Millisecond)
}

func TestConfirmerConfirmBeforeSubmit(t *testing.T) {
	bk := broker.New()
	bk.Start()
	c := NewConfirmer(bk, Auto, 3*time.Second, "")
	var expectedUuid atomic.Bool
	go func() {
		t := <-c.confirmed
		if t == "uuid1" {
			expectedUuid.Store(true)
		}
	}()
	c.Start()
	c.Confirm("uuid1")
	assert.Never(t, func() bool {
		return expectedUuid.Load()
	}, 1*time.Second, 100*time.Millisecond)
	c.Submit("uuid1")
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.True(ct, expectedUuid.Load())
	}, 4*time.Second, 100*time.Millisecond)
}

// TestConfirmerCancelEventCarriesSubmittedUuid pins the generation a cancel
// applies to: the manager uses it to release its serialization slot.
func TestConfirmerCancelEventCarriesSubmittedUuid(t *testing.T) {
	bk := broker.New()
	bk.Start()
	defer bk.Stop()
	events := bk.SubscribeWithFilter("cancel-test", func(e *protobuf.Event) bool {
		return e.GetConfirmationCancelledType() != nil
	})
	c := NewConfirmer(bk, Manual, 0, "")
	c.Start()

	c.Submit("uuid1")
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.Equal(ct, "uuid1", c.status().Submitted)
	}, 3*time.Second, 100*time.Millisecond)

	c.Cancel()
	select {
	case e := <-events:
		assert.Equal(t, "uuid1", e.GetConfirmationCancelledType().GetUuid())
	case <-time.After(5 * time.Second):
		t.Fatal("no confirmation cancelled event")
	}
}

// confirmerNotifications forwards the confirmations a confirmer emits. The
// confirmers' channel is unbuffered, so a reader is needed; no manager is
// involved.
func confirmerNotifications(c *Confirmer) chan string {
	notifications := make(chan string, 4)
	go func() {
		for {
			notifications <- <-c.confirmed
		}
	}()
	return notifications
}

func TestConfirmerForgetCancelledSubmission(t *testing.T) {
	bk := broker.New()
	bk.Start()
	defer bk.Stop()
	c := NewConfirmer(bk, Manual, 0, "")
	c.ForgetCancelledSubmission()
	notifications := confirmerNotifications(c)
	c.Start()

	c.Submit("uuid1")
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.Equal(ct, "uuid1", c.status().Submitted)
	}, 3*time.Second, 10*time.Millisecond)

	c.Cancel()
	// The cancel case clears the submission synchronously, before the manager
	// could see the asynchronous cancel event.
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.Equal(ct, "", c.status().Submitted)
	}, 3*time.Second, 10*time.Millisecond)

	// A late confirmation of the cancelled generation must not emit a
	// confirmation: nothing matches the forgotten submission.
	c.Confirm("uuid1")
	select {
	case uuid := <-notifications:
		t.Fatalf("the cancelled generation was confirmed: %s", uuid)
	case <-time.After(300 * time.Millisecond):
	}
	assert.Empty(t, c.status().Submitted, "a late confirmation must not revive the cancelled submission")

	// A new submission still works after the cancelled one was forgotten.
	c.Submit("uuid2")
	c.Confirm("uuid2")
	select {
	case uuid := <-notifications:
		assert.Equal(t, "uuid2", uuid)
	case <-time.After(5 * time.Second):
		t.Fatal("the new submission was not confirmed")
	}
}

// TestConfirmerCancelKeepsStockSemantics pins the default (Git) behavior: a
// cancel leaves the submitted generation confirmable.
func TestConfirmerCancelKeepsStockSemantics(t *testing.T) {
	bk := broker.New()
	bk.Start()
	defer bk.Stop()
	c := NewConfirmer(bk, Manual, 0, "")
	notifications := confirmerNotifications(c)
	c.Start()

	c.Submit("uuid1")
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.Equal(ct, "uuid1", c.status().Submitted)
	}, 3*time.Second, 10*time.Millisecond)

	c.Cancel()
	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		assert.Equal(ct, "uuid1", c.status().Submitted)
	}, 3*time.Second, 10*time.Millisecond)

	c.Confirm("uuid1")
	select {
	case uuid := <-notifications:
		assert.Equal(t, "uuid1", uuid)
	case <-time.After(5 * time.Second):
		t.Fatal("the submitted generation was not confirmed")
	}
}
