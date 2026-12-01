package server

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	client "github.com/liftbridge-io/liftbridge/client/v3/api"
	proto "github.com/liftbridge-io/liftbridge/server/protocol"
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
}

func (v *clusterView) key() string {
	return strings.Join(v.members, ",") + "|" + strings.Join(v.expected, ",")
}

// brokerAddr is a member's client API address, as it answered a survey.
type brokerAddr struct {
	host string
	port int32
}

// brokerSurvey asks the routed members for their client API addresses. One
// runs at a time per server; concurrent FetchMetadata calls share it and can
// read the replies before it ends.
type brokerSurvey struct {
	seq      uint64
	key      string
	expected map[string]bool
	done     chan struct{}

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

	members, routed, ok := m.meshState()
	if !ok {
		// No Raft or no embedded NATS yet: only the Raft configuration.
		ids, err := m.getClusterServerIDs()
		if err != nil {
			return nil, err
		}
		members, routed = make(map[string]bool), make(map[string]bool)
		for _, id := range ids {
			if id != m.config.Clustering.ServerID {
				members[id] = true
			}
		}
	}
	v := &clusterView{at: time.Now()}
	for id := range members {
		v.members = append(v.members, id)
		if routed[id] {
			v.expected = append(v.expected, id)
		}
	}
	sort.Strings(v.members)
	sort.Strings(v.expected)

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
	if m.cachedBrokerAddrs != nil && m.cachedKey == key && time.Since(m.lastCached) <= m.cachedMaxAge {
		addrs := m.cachedBrokerAddrs
		m.surveyMu.Unlock()
		return addrs, nil
	}
	survey := m.survey
	if survey == nil || survey.key != key {
		survey = m.startSurvey(view)
	}
	m.surveyMu.Unlock()

	wait := surveyWait(ctx)
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-survey.done:
		case <-timer.C:
		}
	} else if wait < 0 {
		<-survey.done
	}
	return survey.snapshot(), nil
}

// surveyWait returns how long a caller waits for the survey: until shortly
// before its deadline (0 if that leaves nothing), or -1 (no limit; the
// survey's own timeout applies) without a deadline.
func surveyWait(ctx context.Context) time.Duration {
	deadline, ok := ctx.Deadline()
	if !ok {
		return -1
	}
	remaining := time.Until(deadline)
	margin := remaining / 10
	if margin < minSurveyWaitMargin {
		margin = minSurveyWaitMargin
	}
	if margin > maxSurveyWaitMargin {
		margin = maxSurveyWaitMargin
	}
	if remaining <= margin {
		return 0
	}
	return remaining - margin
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
		if survey.seq > m.cachedSeq {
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

// filterISR limits each partition's ISR in resp to the listed brokers, so a
// client never meets an ISR member it has no address for.
func filterISR(resp *client.FetchMetadataResponse) {
	listed := make(map[string]bool, len(resp.Brokers))
	for _, broker := range resp.Brokers {
		listed[broker.Id] = true
	}
	for _, stream := range resp.StreamMetadata {
		for _, partition := range stream.Partitions {
			isr := make([]string, 0, len(partition.Isr))
			for _, id := range partition.Isr {
				if listed[id] {
					isr = append(isr, id)
				}
			}
			partition.Isr = isr
		}
	}
}
