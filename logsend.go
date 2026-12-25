package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"
)

const maxBatch = 200 // entries handed on at once

// limiter counts a container's entries by the minute in which they were
// written, so that catching up after a pause loses nothing.
type limiter struct {
	max           int
	minute        time.Time
	count, missed int
}

// take reports whether an entry fits. When a new minute begins it also
// returns how many of the one before did not.
func (l *limiter) take(at time.Time) (fits bool, missed int) {
	if m := at.Truncate(time.Minute); m.After(l.minute) {
		missed, l.minute, l.count, l.missed = l.missed, m, 0, 0
	}
	l.count++
	if l.count > l.max {
		l.missed++
		return false, missed
	}
	return true, missed
}

// over returns what was missed when the minute has passed without another
// entry.
func (l *limiter) over(now time.Time) (missed int) {
	if l.missed > 0 && now.Sub(l.minute) >= time.Minute {
		missed, l.missed = l.missed, 0
	}
	return missed
}

// send turns lines into entries and hands them on until lines is closed. It
// returns the time of the last line.
func (r *logReceiver) send(ctx context.Context, c container, lines <-chan entry, limit *limiter) (last time.Time) {
	var streams [2]joiner
	batch := newBatch(c)
	tick := time.NewTicker(logPause)
	defer tick.Stop()

	leftOut := func(n int, at time.Time) {
		if n > 0 {
			batch.add(entry{at: at, text: fmt.Sprintf("Tracova agent: %d more entries of this minute were left out (LOGS_PER_MINUTE is %d)", n, limit.max)}, plog.SeverityNumberWarn)
		}
	}
	take := func(e entry) {
		fits, missed := limit.take(e.at)
		leftOut(missed, e.at)
		if fits {
			batch.add(e, plog.SeverityNumberUnspecified)
		}
		if batch.records.Len() >= maxBatch {
			r.pass(ctx, batch)
		}
	}
	flush := func(quiet time.Duration) {
		for i := range streams {
			if streams[i].open && time.Since(streams[i].touched) >= quiet {
				if e, ok := streams[i].flush(); ok {
					take(e)
				}
			}
		}
	}
	for {
		select {
		case l, more := <-lines:
			if !more {
				flush(0)
				leftOut(limit.missed, last)
				limit.missed = 0
				r.pass(ctx, batch)
				return last
			}
			if l.at.After(last) {
				last = l.at
			}
			i := 0
			if l.stderr {
				i = 1
			}
			if e, ok := streams[i].add(l, time.Now()); ok {
				take(e)
			}
		case now := <-tick.C:
			flush(logPause)
			leftOut(limit.over(now), now)
			r.pass(ctx, batch)
		}
	}
}

// pass hands the batch on. While Tracova is away the queue is full: it waits,
// and Docker keeps the rest.
func (r *logReceiver) pass(ctx context.Context, b *batch) {
	if b.records.Len() == 0 {
		return
	}
	full := b.logs
	b.reset()
	for {
		err := r.next.ConsumeLogs(ctx, full)
		if err == nil || ctx.Err() != nil {
			return
		}
		if consumererror.IsPermanent(err) {
			r.log.Warn("log entries were lost", zap.Int("entries", full.LogRecordCount()), zap.Error(err))
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

// batch is the entries of one container that were not handed on yet.
type batch struct {
	c       container
	logs    plog.Logs
	records plog.LogRecordSlice
}

func newBatch(c container) *batch {
	b := &batch{c: c}
	b.reset()
	return b
}

func (b *batch) reset() {
	b.logs = plog.NewLogs()
	rl := b.logs.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("service.name", b.c.service())
	rl.Resource().Attributes().PutStr("container.name", b.c.name())
	b.records = rl.ScopeLogs().AppendEmpty().LogRecords()
}

// add appends e; a level it does not name itself is sev.
func (b *batch) add(e entry, sev plog.SeverityNumber) {
	p := parse(strings.ToValidUTF8(e.text, "\uFFFD")) // Tracova refuses a whole request over one bad byte
	if p.severity == plog.SeverityNumberUnspecified {
		p.severity = sev
	}
	rec := b.records.AppendEmpty()
	rec.SetTimestamp(pcommon.NewTimestampFromTime(e.at))
	rec.SetObservedTimestamp(pcommon.NewTimestampFromTime(time.Now()))
	rec.SetSeverityNumber(p.severity)
	rec.Body().SetStr(p.body)
	rec.SetTraceID(p.trace)
	rec.SetSpanID(p.span)
	if len(p.attrs) > 0 {
		_ = rec.Attributes().FromRaw(p.attrs) // JSON has no other types
	}
	if e.stderr {
		rec.Attributes().PutStr("log.iostream", "stderr")
	}
}
