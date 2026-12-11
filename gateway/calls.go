package gateway

import (
	"context"
	"errors"
	"sync"
	"time"

	fleetv1 "cs-agent/proto/fleet/v1"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MaxCallsInFlight bounds the relayed calls outstanding per node.
const MaxCallsInFlight = 32

// Relay errors.
var (
	ErrNotConnected = errors.New("node has no calls stream")
	ErrBusy         = errors.New("too many calls in flight for node")
	ErrDeadline     = errors.New("call deadline exceeded")
)

// callSession is one live Calls stream.
type callSession struct {
	nodeID    int64
	sessionID string
	stream    fleetv1.Fleet_CallsServer
	cancel    context.CancelFunc
	done      chan struct{} // closed when the handler returns
	slots     chan struct{} // in-flight bound

	sendMu sync.Mutex
	closed bool

	mu      sync.Mutex
	pending map[string]chan *fleetv1.CallResponse
}

func (cs *callSession) send(req *fleetv1.CallRequest) error {
	cs.sendMu.Lock()
	defer cs.sendMu.Unlock()
	if cs.closed {
		return ErrNotConnected
	}
	if err := cs.stream.Send(req); err != nil {
		cs.cancel()
		return err
	}
	return nil
}

func (cs *callSession) deliver(r *fleetv1.CallResponse) bool {
	cs.mu.Lock()
	ch, ok := cs.pending[r.GetCorrId()]
	delete(cs.pending, r.GetCorrId())
	cs.mu.Unlock()
	if ok {
		ch <- r // buffered 1, one response per corr_id
	}
	return ok
}

// Calls serves a node's request/response stream: the gateway sends
// CallRequests and the agent answers with CallResponses.
func (s *Server) Calls(stream fleetv1.Fleet_CallsServer) error {
	nodeID, _, ok := NodeFromContext(stream.Context())
	if !ok {
		return status.Error(codes.Unauthenticated, "no node identity")
	}
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	cs := &callSession{
		nodeID:  nodeID,
		stream:  stream,
		cancel:  cancel,
		done:    make(chan struct{}),
		slots:   make(chan struct{}, MaxCallsInFlight),
		pending: map[string]chan *fleetv1.CallResponse{},
	}
	cs.sessionID = s.Registry.Register(nodeID, SessionCalls, sessionCertFromContext(stream.Context()), cancel)
	log := s.Log.With("node", nodeID, "stream", "calls", "session", cs.sessionID)
	s.live.putCalls(cs)
	defer func() {
		s.Registry.Unregister(nodeID, SessionCalls, cs.sessionID)
		s.live.dropCalls(cs)
		cs.sendMu.Lock()
		cs.closed = true
		cs.sendMu.Unlock()
		close(cs.done)
	}()
	log.Info("calls stream open")

	recvErr := make(chan error, 1)
	go func() {
		for {
			r, err := stream.Recv()
			if err != nil {
				recvErr <- err
				return
			}
			if !cs.deliver(r) {
				log.Debug("calls: response for unknown or expired call", "corr_id", r.GetCorrId())
			}
		}
	}()
	select {
	case <-ctx.Done():
		log.Info("calls stream closed", "reason", "replaced or shut down")
		return status.Error(codes.Unavailable, "stream closed by gateway")
	case err := <-recvErr:
		log.Info("calls stream ended", "err", err)
		return nil
	}
}

// Relay sends req to the node over its Calls stream and waits for the
// response or for timeout. req.CorrId and req.DeadlineUnixMs are set here.
func (s *Server) Relay(ctx context.Context, nodeID int64, req *fleetv1.CallRequest, timeout time.Duration) (*fleetv1.CallResponse, error) {
	cs := s.live.callsFor(nodeID)
	if cs == nil {
		return nil, ErrNotConnected
	}
	select {
	case cs.slots <- struct{}{}:
	default:
		return nil, ErrBusy
	}
	defer func() { <-cs.slots }()

	corr := uuid.NewString()
	ch := make(chan *fleetv1.CallResponse, 1)
	cs.mu.Lock()
	cs.pending[corr] = ch
	cs.mu.Unlock()
	defer func() {
		cs.mu.Lock()
		delete(cs.pending, corr)
		cs.mu.Unlock()
	}()

	deadline := time.Now().Add(timeout)
	req.CorrId = corr
	req.DeadlineUnixMs = deadline.UnixMilli()
	if err := cs.send(req); err != nil {
		return nil, ErrNotConnected
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case r := <-ch:
		return r, nil
	case <-cs.done:
		return nil, ErrNotConnected
	case <-timer.C:
		return nil, ErrDeadline
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
