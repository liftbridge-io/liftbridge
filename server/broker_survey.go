package server

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	client "github.com/liftbridge-io/liftbridge/client/v3/api"
	proto "github.com/liftbridge-io/liftbridge/server/protocol"
	gnatsd "github.com/nats-io/nats-server/v2/server"
)

const (
	// clusterViewMaxAge bounds how long the Raft members and routed peers
	// used by FetchMetadata are reused: reading the routes takes the embedded
	// NATS server's lock, so it isn't done on every request.
	clusterViewMaxAge = 250 * time.Millisecond

	// partialBrokerCacheMaxAge bounds how long a broker list that's missing a
	// routed member is reused (a peer that is routed but not answering yet,
	// such as one still starting).
	partialBrokerCacheMaxAge = 5 * time.Second

	// minSurveyWaitMargin and maxSurveyWaitMargin bound the time a caller with
	// a deadline keeps to receive the answer: it stops waiting for the survey
	// 10% of its remaining time, within these bounds, before its deadline.
	minSurveyWaitMargin = 50 * time.Millisecond
	maxSurveyWaitMargin = 250 * time.Millisecond
)

// clusterView is the other Raft members and, among them, those this server
// has a route to (only those can answer a survey).
type clusterView struct {
	at       time.Time
	members  []string // sorted
	expected []string // sorted: members with a route
	routes   []string // sorted: "<member>@<route id>" for each route to a member
}

// key identifies the view for the broker cache. Route IDs are part of it, so
// a member that restarted (possibly on another address) gets a new key even
// if no call saw its route down.
func (v *clusterView) key() string {
	return strings.Join(v.members, ",") + "|" + strings.Join(v.routes, ",")
}

// brokerAddr is a member's client API address, as it answered a survey.
type brokerAddr struct {
	host string
	port int32
}

// brokerSurvey asks the routed members for their client API addresses.
// Concurrent FetchMetadata calls with the same cluster view share one and can
// read the replies before it ends. When the view changes, a new survey starts
// and an older one still running finishes on its own; its result can't
// replace a newer one (seq).
type brokerSurvey struct {
	seq      uint64
	key      string
	expected map[string]bool
	done     chan struct{}
	failed   bool // the survey couldn't run: its (empty) result isn't cached

	mu      sync.Mutex
	replies map[string]brokerAddr
}

func (s *brokerSurvey) snapshot() map[string]brokerAddr {
	s.mu.Lock()
	defer s.mu.Unlock()
	replies := make(map[string]brokerAddr, len(s.replies))
	for id, addr := range s.replies {
		replies[id] = addr
	}
	return replies
}

// complete reports whether every expected member answered.
func (s *brokerSurvey) complete() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.replies) == len(s.expected)
}

// getClusterView returns the other Raft members and which of them this
// server has a route to, reusing a view up to clusterViewMaxAge old.
func (m *metadataAPI) getClusterView() (*clusterView, error) {
	m.surveyMu.Lock()
	if v := m.clusterView; v != nil && time.Since(v.at) < clusterViewMaxAge {
		m.surveyMu.Unlock()
		return v, nil
	}
	m.surveyMu.Unlock()

	ids, err := m.getClusterServerIDs()
	if err != nil {
		return nil, err
	}
	routes := make(map[string][]uint64)
	if m.embeddedNATS != nil {
		if routez, err := m.embeddedNATS.Routez(&gnatsd.RoutezOptions{}); err == nil {
			for _, route := range routez.Routes {
				routes[route.RemoteName] = append(routes[route.RemoteName], route.Rid)
			}
		}
	}
	v := &clusterView{at: time.Now()}
	for _, id := range ids {
		if id == m.config.Clustering.ServerID {
			continue
		}
		v.members = append(v.members, id)
		if rids, ok := routes[id]; ok {
			v.expected = append(v.expected, id)
			for _, rid := range rids {
				v.routes = append(v.routes, fmt.Sprintf("%s@%d", id, rid))
			}
		}
	}
	sort.Strings(v.members)
	sort.Strings(v.expected)
	sort.Strings(v.routes)

	m.surveyMu.Lock()
	m.clusterView = v
	m.surveyMu.Unlock()
	return v, nil
}

// brokerAddrs returns the client API addresses of the other members this
// server can reach: cached when the cluster view hasn't changed, otherwise
// from a survey, shared with concurrent callers. A caller with a deadline gets
// the replies so far shortly before its deadline instead of waiting for the
// whole survey.
func (m *metadataAPI) brokerAddrs(ctx context.Context) (map[string]brokerAddr, error) {
	view, err := m.getClusterView()
	if err != nil {
		return nil, err
	}
	if len(view.expected) == 0 {
		return map[string]brokerAddr{}, nil
	}
	key := view.key()

	m.surveyMu.Lock()
	cached := m.cachedBrokerAddrs != nil && m.cachedKey == key
	if cached && time.Since(m.lastCached) <= m.cachedMaxAge {
		addrs := m.cachedBrokerAddrs
		m.surveyMu.Unlock()
		return addrs, nil
	}
	survey := m.survey
	if survey == nil || survey.key != key {
		survey = m.startSurvey(view)
	}
	if cached {
		// The view hasn't changed but the result expired: serve it while the
		// survey refreshes it. Otherwise a member that is routed but slow to
		// answer (such as one restoring a large snapshot) would stall a
		// caller every time a partial result expires.
		addrs := m.cachedBrokerAddrs
		m.surveyMu.Unlock()
		return addrs, nil
	}
	m.surveyMu.Unlock()

	var timeout <-chan time.Time
	if wait, ok := surveyWait(ctx); ok {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		timeout = timer.C
	}
	select {
	case <-survey.done:
	case <-timeout:
	case <-ctx.Done():
	case <-m.shutdownCh:
	}
	return survey.snapshot(), nil
}

// surveyWait returns how long a caller with a deadline waits for the survey:
// until shortly before its deadline, keeping 10% of its remaining time
// (50-250ms, at most half) to receive the answer. ok is false without a
// deadline: the survey's own timeout applies.
func surveyWait(ctx context.Context) (wait time.Duration, ok bool) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return 0, false
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return 0, true
	}
	margin := remaining / 10
	if margin < minSurveyWaitMargin {
		margin = minSurveyWaitMargin
	}
	if margin > maxSurveyWaitMargin {
		margin = maxSurveyWaitMargin
	}
	if margin > remaining/2 {
		margin = remaining / 2
	}
	return remaining - margin, true
}

// startSurvey starts a survey of the routed members in view. It runs on its
// own context, bounded by defaultFetchBrokerInfoTimeout, whatever the callers
// do. Must be called with surveyMu held.
func (m *metadataAPI) startSurvey(view *clusterView) *brokerSurvey {
	m.surveySeq++
	survey := &brokerSurvey{
		seq:      m.surveySeq,
		key:      view.key(),
		expected: make(map[string]bool, len(view.expected)),
		done:     make(chan struct{}),
		replies:  make(map[string]brokerAddr),
	}
	for _, id := range view.expected {
		survey.expected[id] = true
	}
	m.survey = survey
	m.surveysStarted.Add(1)
	m.startGoroutine(func() { m.runSurvey(survey) })
	return survey
}

func (m *metadataAPI) runSurvey(survey *brokerSurvey) {
	defer func() {
		m.surveyMu.Lock()
		if m.survey == survey {
			m.survey = nil
		}
		// Keep the newest survey's result: an older one finishing later must
		// not replace it.
		if survey.seq > m.cachedSeq && !survey.failed {
			m.cachedSeq = survey.seq
			m.cachedKey = survey.key
			m.cachedBrokerAddrs = survey.snapshot()
			m.lastCached = time.Now()
			m.cachedMaxAge = m.config.MetadataCacheMaxAge
			if !survey.complete() && m.cachedMaxAge > partialBrokerCacheMaxAge {
				m.cachedMaxAge = partialBrokerCacheMaxAge
			}
		}
		m.surveyMu.Unlock()
		close(survey.done)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), defaultFetchBrokerInfoTimeout)
	defer cancel()

	inbox := m.getMetadataReplyInbox()
	sub, err := m.ncRaft.SubscribeSync(inbox)
	if err != nil {
		m.logger.Errorf("Failed to survey cluster members: %v", err)
		survey.failed = true
		return
	}
	defer sub.Unsubscribe()

	req, err := proto.MarshalServerInfoRequest(&proto.ServerInfoRequest{Id: m.config.Clustering.ServerID})
	if err != nil {
		panic(err)
	}
	ask := func() {
		if err := m.ncRaft.PublishRequest(m.getServerInfoInbox(), inbox, req); err != nil {
			m.logger.Errorf("Failed to survey cluster members: %v", err)
		}
	}
	ask()
	// Ask again halfway, for members that missed the first request (such as
	// one that just started and wasn't subscribed yet).
	resend := time.AfterFunc(defaultFetchBrokerInfoTimeout/2, func() {
		if !survey.complete() {
			ask()
		}
	})
	defer resend.Stop()

	for !survey.complete() {
		msg, err := sub.NextMsgWithContext(ctx)
		if err != nil {
			return
		}
		resp, err := proto.UnmarshalServerInfoResponse(msg.Data)
		if err != nil {
			m.logger.Warnf("Received invalid server info response: %v", err)
			continue
		}
		if !survey.expected[resp.Id] {
			continue
		}
		survey.mu.Lock()
		survey.replies[resp.Id] = brokerAddr{host: resp.Host, port: resp.Port}
		survey.mu.Unlock()
	}
}

// brokersResponse lists this server and the other members it can reach, with
// their partition and leader counts.
func (m *metadataAPI) brokersResponse(addrs map[string]brokerAddr) []*client.Broker {
	var (
		partitionCounts = m.BrokerPartitionCounts()
		leaderCounts    = m.BrokerLeaderCounts()
		self            = m.config.Clustering.ServerID
		selfAddr        = m.getConnectionAddress()
	)
	brokers := []*client.Broker{{
		Id:             self,
		Host:           selfAddr.Host,
		Port:           int32(selfAddr.Port),
		PartitionCount: int32(partitionCounts[self]),
		LeaderCount:    int32(leaderCounts[self]),
	}}
	ids := make([]string, 0, len(addrs))
	for id := range addrs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		brokers = append(brokers, &client.Broker{
			Id:             id,
			Host:           addrs[id].host,
			Port:           addrs[id].port,
			PartitionCount: int32(partitionCounts[id]),
			LeaderCount:    int32(leaderCounts[id]),
		})
	}
	return brokers
}
