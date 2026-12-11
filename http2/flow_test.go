// Copyright 2014 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package http2

import "testing"

func TestInFlowTake(t *testing.T) {
	var f inflow
	f.init(100)
	if !f.take(40) {
		t.Fatalf("f.take(40) from 100: got false, want true")
	}
	if !f.take(40) {
		t.Fatalf("f.take(40) from 60: got false, want true")
	}
	if f.take(40) {
		t.Fatalf("f.take(40) from 20: got true, want false")
	}
	if !f.take(20) {
		t.Fatalf("f.take(20) from 20: got false, want true")
	}
}

func TestInflowAddSmall(t *testing.T) {
	var f inflow
	f.init(0)
	// Adding even a small amount when there is no flow causes an immediate send.
	if got, want := f.add(1), int32(1); got != want {
		t.Fatalf("f.add(1) to 1 = %v, want %v", got, want)
	}
}

func TestInflowAdd(t *testing.T) {
	var f inflow
	f.init(10 * inflowMinRefresh)
	if got, want := f.add(inflowMinRefresh-1), int32(0); got != want {
		t.Fatalf("f.add(minRefresh - 1) = %v, want %v", got, want)
	}
	if got, want := f.add(1), int32(inflowMinRefresh); got != want {
		t.Fatalf("f.add(minRefresh) = %v, want %v", got, want)
	}
}

func TestTakeInflows(t *testing.T) {
	var a, b inflow
	a.init(10)
	b.init(20)
	if !takeInflows(&a, &b, 5) {
		t.Fatalf("takeInflows(a, b, 5) from 10, 20: got false, want true")
	}
	if takeInflows(&a, &b, 6) {
		t.Fatalf("takeInflows(a, b, 6) from 5, 15: got true, want false")
	}
	if !takeInflows(&a, &b, 5) {
		t.Fatalf("takeInflows(a, b, 5) from 5, 15: got false, want true")
	}
}

func TestOutFlow(t *testing.T) {
	var st outflow
	var conn connOutflow
	st.conn = &conn
	st.add(3)
	conn.add(2)

	if got, ok := st.available(); !ok || got != 2 {
		t.Errorf("available = %d, %v; want 2, true", got, ok)
	}

	st.take(2)
	if got, want := conn.n, int32(0); got != want {
		t.Errorf("after taking 2, conn = %d; want %d", got, want)
	}
	if got, ok := st.available(); !ok || got != 0 {
		t.Errorf("after taking 2, stream = %d, %v; want 0, true", got, ok)
	}
}

func TestOutFlowAdd(t *testing.T) {
	var f outflow
	f.conn = &connOutflow{}
	f.conn.add(1<<31 - 1)
	if !f.add(1) {
		t.Fatal("failed to add 1")
	}
	if !f.add(-1) {
		t.Fatal("failed to add -1")
	}
	if got, ok := f.available(); !ok || got != 0 {
		t.Fatalf("size = %d, %v; want 0, true", got, ok)
	}
	if !f.add(1<<31 - 1) {
		t.Fatal("failed to add 2^31-1")
	}
	if got, ok := f.available(); !ok || got != 1<<31-1 {
		t.Fatalf("size = %d, %v; want %d, true", got, ok, 1<<31-1)
	}
	if f.add(1) {
		t.Fatal("adding 1 to max shouldn't be allowed")
	}
}

func TestOutFlowAddOverflow(t *testing.T) {
	var f outflow
	f.conn = &connOutflow{}
	f.conn.add(1<<31 - 1)
	if !f.add(0) {
		t.Fatal("failed to add 0")
	}
	if !f.add(-1) {
		t.Fatal("failed to add -1")
	}
	if !f.add(0) {
		t.Fatal("failed to add 0")
	}
	if !f.add(1) {
		t.Fatal("failed to add 1")
	}
	if !f.add(1) {
		t.Fatal("failed to add 1")
	}
	if !f.add(0) {
		t.Fatal("failed to add 0")
	}
	if !f.add(-3) {
		t.Fatal("failed to add -3")
	}
	if got, ok := f.available(); !ok || got != -2 {
		t.Fatalf("size = %d, %v; want -2, true", got, ok)
	}
	if !f.add(1<<31 - 1) {
		t.Fatal("failed to add 2^31-1")
	}
	if got, ok := f.available(); !ok || got != 1+-3+(1<<31-1) {
		t.Fatalf("size = %d, %v; want %d, true", got, ok, 1+-3+(1<<31-1))
	}

}

// Changing SETTINGS_INITIAL_WINDOW_SIZE adjusts the flow control window of
// every stream on the connection without walking (or modifying) the streams.
// A stream pushed over the limit by the change is detected lazily, as a
// connection-level flow control error.
func TestOutFlowChangeInitialWindowSize(t *testing.T) {
	var conn connOutflow
	conn.init()
	conn.add(maxFlowWindow - initialWindowSize) // conn-level flow is large
	streams := make([]outflow, 3)
	for i := range streams {
		streams[i].conn = &conn
	}
	const windowIncrease = 1000
	if !streams[1].add(windowIncrease) {
		t.Fatalf("failed to add %d", windowIncrease)
	}

	if !conn.changeInitialWindowSize(maxFlowWindow - windowIncrease) {
		t.Fatalf("changeInitialWindowSize(%d) = false, want true", maxFlowWindow-windowIncrease)
	}
	for i, want := range []int32{0, windowIncrease, 0} {
		if got := streams[i].delta; got != want {
			t.Errorf("after SETTINGS change, stream %d delta = %d; want %d (unmodified)", i, got, want)
		}
	}
	for i, want := range []int32{maxFlowWindow - windowIncrease, maxFlowWindow, maxFlowWindow - windowIncrease} {
		if got, ok := streams[i].available(); !ok || got != want {
			t.Errorf("after SETTINGS change, stream %d available = %d, %v; want %d, true", i, got, ok, want)
		}
	}

	// One more byte puts stream 1 over the limit.
	if !conn.changeInitialWindowSize(maxFlowWindow - windowIncrease + 1) {
		t.Fatalf("changeInitialWindowSize(%d) = false, want true", maxFlowWindow-windowIncrease+1)
	}
	if got, ok := streams[0].available(); !ok || got != maxFlowWindow-windowIncrease+1 {
		t.Errorf("stream 0 available = %d, %v; want %d, true", got, ok, maxFlowWindow-windowIncrease+1)
	}
	if got, ok := streams[1].available(); ok || got != 0 {
		t.Errorf("stream 1 available = %d, %v; want 0, false", got, ok)
	}
	if !conn.flowErr {
		t.Errorf("conn.flowErr = false after stream window exceeded limit; want true")
	}
	// Once a flow control error is observed, all sending is blocked.
	if got, ok := streams[0].available(); ok || got != 0 {
		t.Errorf("after flow control error, stream 0 available = %d, %v; want 0, false", got, ok)
	}

	// An initial window size beyond the limit is rejected outright.
	var conn2 connOutflow
	conn2.init()
	if conn2.changeInitialWindowSize(maxFlowWindow + 1) {
		t.Errorf("changeInitialWindowSize(%d) = true, want false", int64(maxFlowWindow)+1)
	}
	if !conn2.flowErr {
		t.Errorf("conn.flowErr = false after invalid initial window size; want true")
	}
}
