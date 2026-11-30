package server

import (
	"time"

	gnatsd "github.com/nats-io/nats-server/v2/server"
)

const (
	// meshCheckInterval is how often the route mesh is checked.
	meshCheckInterval = 5 * time.Second
	// meshMissingWarnAfter is how long a Raft member may lack a route to this
	// server before it is reported.
	meshMissingWarnAfter = 15 * time.Second
)

// startMeshCheck starts a goroutine that compares the metadata Raft group's
// members with the servers this node has NATS routes to. NATS routes deliver
// one hop only, so a member without a direct route can't exchange messages
// with this server even when both reach a third: replication, acks and
// publishes between them are lost until the route is back. nats-server
// re-dials broken routes; this makes a missing one visible in the logs.
func (s *Server) startMeshCheck() {
	s.startGoroutine(func() {
		var (
			ticker      = time.NewTicker(meshCheckInterval)
			missingFrom = make(map[string]time.Time)
			reported    = make(map[string]bool)
		)
		defer ticker.Stop()
		for {
			select {
			case <-s.shutdownCh:
				return
			case <-ticker.C:
			}
			members, routed, ok := s.meshState()
			if !ok {
				continue
			}
			now := time.Now()
			for id := range members {
				if routed[id] {
					if reported[id] {
						s.logger.Infof("Route to server %s restored", id)
					}
					delete(missingFrom, id)
					delete(reported, id)
					continue
				}
				since, missing := missingFrom[id]
				if !missing {
					missingFrom[id] = now
					continue
				}
				if !reported[id] && now.Sub(since) >= meshMissingWarnAfter {
					s.logger.Warnf("No route to server %s for %s: messages between this server "+
						"and it can't be delivered. Check that it is running and reachable at "+
						"its clustering.listen/advertise address, and that clustering.seeds, "+
						"clustering.secret and clustering.tls match on both", id, now.Sub(since).Round(time.Second))
					reported[id] = true
				}
			}
			for id := range missingFrom {
				if _, ok := members[id]; !ok {
					delete(missingFrom, id)
					delete(reported, id)
				}
			}
		}
	})
}

// meshState returns the other members of the metadata Raft group and the
// servers this node has a route to, by server ID (the NATS server name).
func (s *Server) meshState() (members, routed map[string]bool, ok bool) {
	node := s.getRaft()
	if node == nil || s.embeddedNATS == nil {
		return nil, nil, false
	}
	future := node.GetConfiguration()
	if err := future.Error(); err != nil {
		return nil, nil, false
	}
	self := s.config.Clustering.ServerID
	members = make(map[string]bool)
	for _, server := range future.Configuration().Servers {
		if id := string(server.ID); id != self {
			members[id] = true
		}
	}
	routez, err := s.embeddedNATS.Routez(&gnatsd.RoutezOptions{})
	if err != nil {
		return nil, nil, false
	}
	routed = make(map[string]bool)
	for _, route := range routez.Routes {
		routed[route.RemoteName] = true
	}
	return members, routed, true
}

// reachesMetadataLeader reports whether this server can exchange messages with
// the metadata leader: it is the leader, or it has a NATS route to it. (The
// in-process NATS connection itself is always up while the server runs.)
func (s *Server) reachesMetadataLeader() bool {
	node := s.getRaft()
	if node == nil || s.embeddedNATS == nil {
		return false
	}
	leader := string(node.Leader())
	if leader == "" {
		return false
	}
	if leader == s.config.Clustering.ServerID {
		return true
	}
	routez, err := s.embeddedNATS.Routez(&gnatsd.RoutezOptions{})
	if err != nil {
		return false
	}
	for _, route := range routez.Routes {
		if route.RemoteName == leader {
			return true
		}
	}
	return false
}
