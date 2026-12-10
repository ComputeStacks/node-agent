package client

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	fleetv1 "cs-agent/proto/fleet/v1"
	"cs-agent/store"
)

// connectState is one Connect stream's changelog position.
type connectState struct {
	consume bool
	// cursor is the highest seq sent on this stream (or the gateway's
	// resume_after): the next batch starts after it.
	cursor int64
	// inflight holds the high_water of each batch sent and not yet ingested.
	inflight       []int64
	lastAdvertised time.Time
}

// connectOnce runs one Connect stream until it fails or ctx ends. It returns
// the time the gateway answered Hello (zero if it never did).
func (c *Client) connectOnce(ctx context.Context, fc fleetv1.FleetClient) (time.Time, error) {
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()

	stream, err := fc.Connect(sctx)
	if err != nil {
		return time.Time{}, err
	}
	instanceID, err := c.d.Store.InstanceID(ctx)
	if err != nil {
		return time.Time{}, err
	}
	hw, err := c.localHighWater(ctx)
	if err != nil {
		return time.Time{}, err
	}
	if err := stream.Send(&fleetv1.NodeMsg{Msg: &fleetv1.NodeMsg_Hello{Hello: &fleetv1.Hello{
		InstanceId: instanceID, AgentVersion: c.d.AgentVersion, HighWater: hw,
	}}}); err != nil {
		return time.Time{}, err
	}

	msgs := make(chan *fleetv1.GatewayMsg)
	errc := make(chan error, 1)
	go func() {
		for {
			m, err := stream.Recv()
			if err != nil {
				errc <- err
				return
			}
			select {
			case msgs <- m:
			case <-sctx.Done():
				return
			}
		}
	}()

	// Nothing but Hello goes up before the gateway's HelloAck.
	var ack *fleetv1.HelloAck
	for ack == nil {
		select {
		case <-ctx.Done():
			return time.Time{}, ctx.Err()
		case err := <-errc:
			return time.Time{}, err
		case m := <-msgs:
			ack = m.GetHelloAck()
		}
	}
	established := time.Now()
	st := &connectState{}
	c.applyHelloAck(st, ack)

	hbc := make(chan *fleetv1.Heartbeat, 1)
	go c.heartbeats(sctx, hbc)

	poll := time.NewTicker(c.t.Poll)
	defer poll.Stop()

	send := func(m *fleetv1.NodeMsg) error { return stream.Send(m) }
	if err := c.pump(ctx, st, send); err != nil {
		return established, err
	}
	if err := c.flushCert(send); err != nil {
		return established, err
	}
	for {
		select {
		case <-ctx.Done():
			return established, ctx.Err()
		case err := <-errc:
			return established, err
		case m := <-msgs:
			switch {
			case m.GetHelloAck() != nil:
				c.applyHelloAck(st, m.GetHelloAck())
			case m.GetAck() != nil:
				c.applyAck(ctx, st, m.GetAck())
			}
			if err := c.pump(ctx, st, send); err != nil {
				return established, err
			}
		case hb := <-hbc:
			if err := send(&fleetv1.NodeMsg{Msg: &fleetv1.NodeMsg_Heartbeat{Heartbeat: hb}}); err != nil {
				return established, err
			}
		case <-c.certNotify:
			if err := c.flushCert(send); err != nil {
				return established, err
			}
		case <-poll.C:
			if err := c.pump(ctx, st, send); err != nil {
				return established, err
			}
		}
	}
}

// applyHelloAck installs a (possibly mid-stream) policy: the changelog
// restarts after resume_after with nothing in flight.
func (c *Client) applyHelloAck(st *connectState, a *fleetv1.HelloAck) {
	c.mu.Lock()
	c.certsByAgent = a.GetDockerCertsByAgent()
	c.mu.Unlock()
	if st.consume != a.GetConsume() {
		c.log.Info("fleet changelog consumption", "consume", a.GetConsume(), "resume_after", a.GetResumeAfter())
	}
	st.consume = a.GetConsume()
	st.cursor = a.GetResumeAfter()
	st.inflight = nil
	st.lastAdvertised = time.Time{}
}

// applyAck retires ingested batches and moves the acked (projected)
// watermark. Acks are ignored while not consuming, and a projected seq beyond
// anything sent on this stream is refused so pruning can never pass rows the
// controller has not seen.
func (c *Client) applyAck(ctx context.Context, st *connectState, a *fleetv1.Ack) {
	if !st.consume {
		return
	}
	n := 0
	for _, hw := range st.inflight {
		if hw > a.GetIngestedSeq() {
			st.inflight[n] = hw
			n++
		}
	}
	st.inflight = st.inflight[:n]

	p := a.GetProjectedSeq()
	if p <= 0 {
		return
	}
	if p > st.cursor {
		c.log.Warn("fleet ack projected beyond what was sent; ignored", "projected_seq", p, "sent", st.cursor)
		return
	}
	if err := c.d.Store.SetChangelogAcked(ctx, p); err != nil {
		c.log.Warn("set changelog acked failed", "error", err)
	}
}

// pump sends changelog batches while consuming and fewer than maxUnacked are
// in flight. The batches carry exactly what GET /v1/admin/changelog returns
// to a node_maintenance-aware controller, and record the same advertised
// serve for `maintenance on --wait`.
func (c *Client) pump(ctx context.Context, st *connectState, send func(*fleetv1.NodeMsg) error) error {
	for st.consume && len(st.inflight) < maxUnacked {
		entries, hw, err := c.d.Store.ChangelogPage(ctx, st.cursor, "", batchLimit, true)
		if err != nil {
			return err
		}
		if hw <= st.cursor {
			// Caught up. Keep the advertised serve fresh so --wait sees a live reader.
			if len(st.inflight) == 0 && time.Since(st.lastAdvertised) >= c.t.AdvertiseEvery {
				c.recordAdvertised(ctx, st, st.cursor)
			}
			return nil
		}
		batch, err := buildBatch(entries, hw)
		if err != nil {
			return err
		}
		if err := send(&fleetv1.NodeMsg{Msg: &fleetv1.NodeMsg_ChangeBatch{ChangeBatch: batch}}); err != nil {
			return err
		}
		st.cursor = hw
		st.inflight = append(st.inflight, hw)
		c.recordAdvertised(ctx, st, hw)
	}
	return nil
}

func (c *Client) recordAdvertised(ctx context.Context, st *connectState, hw int64) {
	now := time.Now()
	if err := c.d.Store.RecordAdvertisedServe(ctx, hw, now.Unix()); err != nil {
		c.log.Warn("record advertised changelog serve failed", "error", err)
		return
	}
	st.lastAdvertised = now
}

// buildBatch encodes each entry as the same JSON object the HTTP changelog
// page carries.
func buildBatch(entries []store.ChangelogEntry, hw int64) (*fleetv1.ChangeBatch, error) {
	b := &fleetv1.ChangeBatch{HighWater: hw, Entries: make([]*fleetv1.Entry, 0, len(entries))}
	for _, e := range entries {
		j, err := json.Marshal(e)
		if err != nil {
			return nil, fmt.Errorf("fleet: encode changelog entry %d: %w", e.Seq, err)
		}
		b.Entries = append(b.Entries, &fleetv1.Entry{Seq: e.Seq, EntityType: e.EntityType, Json: j})
	}
	return b, nil
}

// localHighWater is the highest changelog seq, found by paging forward from
// the acked watermark (the unacked tail is normally short). The scan is
// bounded; past the bound it reports the highest seq reached.
func (c *Client) localHighWater(ctx context.Context) (int64, error) {
	hw, err := c.d.Store.GetChangelogAcked(ctx)
	if err != nil {
		return 0, err
	}
	for i := 0; i < helloScanPages; i++ {
		_, next, err := c.d.Store.ChangelogPage(ctx, hw, "", 1000, true)
		if err != nil {
			return 0, err
		}
		if next <= hw {
			break
		}
		hw = next
	}
	return hw, nil
}

func (c *Client) flushCert(send func(*fleetv1.NodeMsg) error) error {
	s := c.takePendingCert()
	if s == nil {
		return nil
	}
	if err := send(&fleetv1.NodeMsg{Msg: &fleetv1.NodeMsg_DockerCertState{DockerCertState: s}}); err != nil {
		c.requeueCert(s)
		return err
	}
	return nil
}

// heartbeats checks dockerd now and every Heartbeat interval, handing the
// latest result to out (a stale unsent one is replaced).
func (c *Client) heartbeats(ctx context.Context, out chan *fleetv1.Heartbeat) {
	t := time.NewTicker(c.t.Heartbeat)
	defer t.Stop()
	for {
		hb := c.dockerChecker.heartbeat(ctx)
		if ctx.Err() != nil {
			return
		}
		select {
		case <-out:
		default:
		}
		out <- hb
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
