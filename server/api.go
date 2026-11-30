package server

import (
	"context"
	"fmt"
	"hash/crc32"
	"io"
	"strings"
	"sync"
	"time"

	gnatsd "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	client "github.com/liftbridge-io/liftbridge-api/v2/go"
	"github.com/liftbridge-io/liftbridge/server/encryption"
	proto "github.com/liftbridge-io/liftbridge/server/protocol"
)

const (
	waitForNewMessages int64 = -1
	asyncAckTimeout          = 5 * time.Second
)

var hasher = crc32.ChecksumIEEE

// apiServer implements the gRPC server interface clients interact with.
type apiServer struct {
	client.UnimplementedAPIServer
	*Server
}

const (
	// leaderInterestWait bounds how long a publish waits for this node's NATS
	// server to learn of a new partition leader's subscription.
	leaderInterestWait = 250 * time.Millisecond
	// leaderInterestWindow is how long after a partition leader change
	// publishes may wait for it.
	leaderInterestWindow = 5 * time.Second
)

// waitForLeaderInterest waits briefly until this node's NATS server knows a
// subscriber for a stream partition's subject. NATS delivers only to known
// interest, and over routes a new partition leader's subscription reaches the
// other nodes a moment after it subscribes: a publish in that window would be
// dropped. So right after a leader change (leaderInterestWindow), a publish
// waits up to leaderInterestWait, or the context's deadline, for it. If the
// subscription doesn't arrive, the partition isn't waited for again until its
// next leader change, and the publish goes ahead as it would have before (a
// leader that's gone is handled by failover; publishes with acks time out).
// Publishes to a partition that has interest, or whose leader didn't change
// recently, never wait.
func (a *apiServer) waitForLeaderInterest(ctx context.Context, stream string, partition int32, subject string) {
	acc := a.natsAccount
	if acc == nil || acc.SubscriptionInterest(subject) {
		return
	}
	p := a.metadata.GetPartition(stream, partition)
	if p == nil {
		return
	}
	leader, epoch := p.GetLeader()
	if leader == "" || p.interestWaitFailed.Load() == epoch+1 ||
		time.Since(time.Unix(0, p.leaderChangedAt.Load())) > leaderInterestWindow {
		return
	}
	deadline := time.Now().Add(leaderInterestWait)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	for wait := time.Millisecond; time.Now().Before(deadline); wait *= 2 {
		if remaining := time.Until(deadline); wait > remaining {
			wait = remaining
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		if acc.SubscriptionInterest(subject) {
			return
		}
	}
	p.interestWaitFailed.Store(epoch + 1)
}

// enforce authorization policy per action/subject/object
func (a *apiServer) enforcePolicy(subject, object, action string) (bool, error) {

	a.authzEnforcer.authzLock.RLock()

	defer a.authzEnforcer.authzLock.RUnlock()

	return a.authzEnforcer.enforcer.Enforce(subject, object, action)
}

// CreateStream creates a new stream attached to a NATS subject. It returns an
// AlreadyExists status code if a stream with the given subject and name
// already exists.
func (a *apiServer) CreateStream(ctx context.Context, req *client.CreateStreamRequest) (
	*client.CreateStreamResponse, error) {

	resp := &client.CreateStreamResponse{}
	if req.ReplicationFactor == 0 {
		req.ReplicationFactor = 1
	}
	if req.Partitions == 0 {
		req.Partitions = 1
	}
	a.logger.Debugf("api: CreateStream [name=%s, subject=%s, partitions=%d, replicationFactor=%d]",
		req.Name, req.Subject, req.Partitions, req.ReplicationFactor)

	if req.Name == "" {
		a.logger.Errorf("api: Failed to create stream: name cannot be empty")
		return nil, status.Error(codes.InvalidArgument, "Name cannot be empty")
	}
	if req.Subject == "" || !isValidSubject(req.Subject) {
		a.logger.Errorf("api: Failed to create stream: subject is invalid")
		return nil, status.Error(codes.InvalidArgument, "Subject is invalid")
	}
	if isReservedStream(req.Name) {
		a.logger.Errorf("api: Failed to create stream: stream is reserved")
		return nil, status.Error(codes.InvalidArgument, "Stream is reserved")
	}

	partitions := make([]*proto.Partition, req.Partitions)
	for i := int32(0); i < req.Partitions; i++ {
		partitions[i] = &proto.Partition{
			Subject:           req.Subject,
			Stream:            req.Name,
			Group:             req.Group,
			ReplicationFactor: req.ReplicationFactor,
			Id:                i,
		}
	}

	stream := &proto.Stream{
		Name:       req.Name,
		Subject:    req.Subject,
		Partitions: partitions,
		Config:     getStreamConfig(req),
	}

	e := a.ensureAuthorizationPermission(ctx, req.Name, "CreateStream")
	if e != nil {
		a.logger.Errorf("api: Failed to authorize call on resource: %v", e)
		return nil, e
	}

	if st := a.ensureSubjectsAllowed(streamSubjects(req.Subject, req.Partitions), true, req.Name); st != nil {
		a.logger.Errorf("api: Failed to create stream %s: %v", req.Name, st.Message())
		return nil, st.Err()
	}

	err := a.ensureCreateStreamPrecondition(req)
	if err != nil {
		a.logger.Errorf("api: Failed to create stream %s: %v", req.Name, err)
		return nil, err.Err()
	}

	if e := a.metadata.CreateStream(ctx, &proto.CreateStreamOp{Stream: stream}); e != nil {
		if e.Code() != codes.AlreadyExists {
			a.logger.Errorf("api: Failed to create stream %s: %v", req.Name, e.Err())
		}
		return nil, e.Err()
	}

	return resp, nil
}

// DeleteStream deletes a stream attached to a NATS subject.
func (a *apiServer) DeleteStream(ctx context.Context, req *client.DeleteStreamRequest) (
	*client.DeleteStreamResponse, error) {

	resp := &client.DeleteStreamResponse{}
	a.logger.Debugf("api: DeleteStream [name=%s]",
		req.Name)

	err := a.ensureAuthorizationPermission(ctx, req.Name, "DeleteStream")
	if err != nil {
		a.logger.Errorf("api: Failed to authorize call on resource: %v", err)
		return nil, err
	}

	if isReservedStream(req.Name) {
		a.logger.Errorf("api: Failed to delete stream: stream is reserved")
		return nil, status.Error(codes.InvalidArgument, "Stream is reserved")
	}

	if e := a.metadata.DeleteStream(ctx, &proto.DeleteStreamOp{
		Stream: req.Name,
	}); e != nil {
		a.logger.Errorf("api: Failed to delete stream %v: %v", req.Name, e.Err())
		return nil, e.Err()
	}

	return resp, nil
}

// PauseStream pauses a stream's partitions. If no partitions are specified,
// all of the stream's partitions will be paused. Partitions are resumed when
// they are published to via the Liftbridge Publish API.
func (a *apiServer) PauseStream(ctx context.Context, req *client.PauseStreamRequest) (
	*client.PauseStreamResponse, error) {

	resp := &client.PauseStreamResponse{}
	a.logger.Debugf("api: PauseStream [name=%s, partitions=%v, resumeAll=%v]",
		req.Name, req.Partitions, req.ResumeAll)

	err := a.ensureAuthorizationPermission(ctx, req.Name, "PauseStream")
	if err != nil {
		a.logger.Errorf("api: Failed to authorize call on resource: %v", err)
		return nil, err
	}

	if isReservedStream(req.Name) {
		a.logger.Errorf("api: Failed to pause stream: stream is reserved")
		return nil, status.Error(codes.InvalidArgument, "Stream is reserved")
	}

	if len(req.Partitions) == 0 {
		stream := a.metadata.GetStream(req.Name)
		if stream == nil {
			return nil, status.Error(codes.NotFound, "stream not found")
		}
		for _, partition := range stream.GetPartitions() {
			req.Partitions = append(req.Partitions, partition.Id)
		}
	}

	if e := a.metadata.PauseStream(ctx, &proto.PauseStreamOp{
		Stream:     req.Name,
		Partitions: req.Partitions,
		ResumeAll:  req.ResumeAll,
	}); e != nil {
		a.logger.Errorf("api: Failed to pause stream %v: %v", req.Name, e.Err())
		return nil, e.Err()
	}

	return resp, nil
}

// SetStreamReadonly sets the readonly status on a stream's partitions. If no
// partitions are specified, all of the stream's partitions will have their
// readonly status set.
func (a *apiServer) SetStreamReadonly(ctx context.Context, req *client.SetStreamReadonlyRequest) (
	*client.SetStreamReadonlyResponse, error) {

	resp := &client.SetStreamReadonlyResponse{}
	a.logger.Debugf("api: SetStreamReadonly [name=%s, partitions=%v, readonly=%v]",
		req.Name, req.Partitions, req.Readonly)

	err := a.ensureAuthorizationPermission(ctx, req.Name, "SetStreamReadonly")
	if err != nil {
		a.logger.Errorf("api: Failed to authorize call on resource: %v", err)
		return nil, err
	}

	if isReservedStream(req.Name) {
		a.logger.Errorf("api: Failed to set stream readonly flag: stream is reserved")
		return nil, status.Error(codes.InvalidArgument, "Stream is reserved")
	}

	if len(req.Partitions) == 0 {
		stream := a.metadata.GetStream(req.Name)
		if stream == nil {
			return nil, status.Error(codes.NotFound, "stream not found")
		}
		for _, partition := range stream.GetPartitions() {
			req.Partitions = append(req.Partitions, partition.Id)
		}
	}

	if e := a.metadata.SetStreamReadonly(ctx, &proto.SetStreamReadonlyOp{
		Stream:     req.Name,
		Partitions: req.Partitions,
		Readonly:   req.Readonly,
	}); e != nil {
		a.logger.Errorf("api: Failed to set stream readonly flag %v: %v", req.Name, e.Err())
		return nil, e.Err()
	}

	return resp, nil
}

// Subscribe creates an ephemeral subscription for the given stream partition.
// It begins to receive messages starting at the given offset and waits for new
// messages when it reaches the end of the partition. If the subscriber is part
// of a consumer group, this will ensure only one member of the group is
// subscribed to a given partition at a time. Use the request context to close
// the subscription.
func (a *apiServer) Subscribe(req *client.SubscribeRequest, out client.API_SubscribeServer) error {
	// Authorize before SubscribeInternal: subscribing has side effects (a
	// group subscription replaces the partition's current group member, and
	// Resume resumes a paused stream).
	if e := a.ensureSubscribePermission(out.Context(), req); e != nil {
		a.logger.Errorf("api: Failed to authorize call on resource: %v", e)
		return e
	}

	sub, err := a.SubscribeInternal(out.Context(), req)
	if err != nil {
		return err
	}
	defer sub.Close()

	// Send an empty message which signals the subscription was successfully
	// created.
	if err := out.Send(&client.Message{}); err != nil {
		return err
	}

	var (
		msgC    = sub.Messages()
		errC    = sub.Errors()
		closedC = sub.Closed()
	)

	for {
		select {
		case <-out.Context().Done():
			return nil
		case <-closedC:
			return nil
		case m := <-msgC:
			if err := out.Send(m); err != nil {
				return err
			}
		case err := <-errC:
			return err.Err()
		}
	}
}

// SubscribeInternal creates an ephemeral subscription for the given stream
// partition. It begins to receive messages starting at the given offset and
// waits for new messages when it reaches the end of the partition. If the
// subscriber is part of a consumer group, this will ensure only one member of
// the group is subscribed to a given partition at a time. Use the request
// context to close the subscription. This is a non-gRPC API for internal use.
func (a *apiServer) SubscribeInternal(ctx context.Context, req *client.SubscribeRequest) (
	*subscription, error) {

	var (
		group    string
		consumer string
	)
	if req.Consumer != nil {
		group = req.Consumer.GroupId
		consumer = req.Consumer.ConsumerId
	}
	a.logger.Debugf("api: Subscribe "+
		"[stream=%s, partition=%d, start=%s, offset=%d, timestamp=%d, group=%s, consumer=%s, reverse=%v]",
		req.Stream, req.Partition, req.StartPosition, req.StartOffset, req.StartTimestamp, group, consumer, req.Reverse)

	if group != "" && consumer == "" {
		a.logger.Errorf("api: Failed to subscribe to partition: no consumer id provided")
		return nil, status.Error(codes.InvalidArgument,
			"Consumer id cannot be empty when group id is provided")
	}

	partition := a.metadata.GetPartition(req.Stream, req.Partition)
	if partition == nil {
		a.logger.Errorf("api: Failed to subscribe to partition "+
			"[stream=%s, partition=%d]: no such partition",
			req.Stream, req.Partition)
		return nil, status.Error(codes.NotFound, "No such partition")
	}

	leader, _ := partition.GetLeader()
	if leader != a.config.Clustering.ServerID {
		if req.ReadISRReplica {
			if group != "" {
				// Consumer groups are not compatible with ReadISRReplica.
				a.logger.Errorf("api: Failed to subscribe to partition %s: consumer groups "+
					"not compatible with ReadISRReplica", partition)
				return nil, status.Error(codes.InvalidArgument,
					"Consumer groups not compatible with ReadISRReplica")
			}
			a.logger.Info("api: Accepting subscription to partition %s: server not stream leader", partition)
		} else {
			a.logger.Errorf("api: Failed to subscribe to partition %s: server not stream leader", partition)
			return nil, status.Error(codes.FailedPrecondition, "Server not partition leader")
		}
	}

	sub, err := a.subscribe(ctx, partition, req)
	if err != nil {
		a.logger.Errorf("api: Failed to subscribe to partition %s: %v", partition, err.Err())
		return nil, err.Err()
	}

	return sub, nil
}

// FetchMetadata retrieves the latest cluster metadata, including stream broker
// information.
func (a *apiServer) FetchMetadata(ctx context.Context, req *client.FetchMetadataRequest) (
	*client.FetchMetadataResponse, error) {
	a.logger.Debugf("api: FetchMetadata [streams=%s, groups=%s]", req.Streams, req.Groups)

	e := a.ensureAuthorizationPermission(ctx, "*", "FetchMetadata")
	if e != nil {
		a.logger.Errorf("api: Failed to authorize call on resource: %v", e)
		return nil, e
	}

	resp, err := a.metadata.FetchMetadata(ctx, req)
	if err != nil {
		a.logger.Errorf("api: Failed to fetch metadata: %v", err.Err())
		return nil, err.Err()
	}

	return resp, nil
}

// FetchPartitionMetadata retrieves metatadata from the partition leader. This
// is mainly useful when client would like to know the high watermark and
// newest offset for a partition.
func (a *apiServer) FetchPartitionMetadata(ctx context.Context, req *client.FetchPartitionMetadataRequest) (
	*client.FetchPartitionMetadataResponse, error) {
	a.logger.Debugf("api: FetchPartitionMetadata [stream=%s, partition=%d]", req.Stream, req.Partition)

	e := a.ensureAuthorizationPermission(ctx, req.Stream, "FetchPartitionMetadata")
	if e != nil {
		a.logger.Errorf("api: Failed to authorize call on resource: %v", e)
		return nil, e
	}

	resp, err := a.metadata.FetchPartitionMetadata(ctx, req)
	if err != nil {
		a.logger.Errorf("api: Failed to fetch partition metadata: %v", err.Err())
		return nil, err.Err()
	}
	return resp, nil
}

// Publish a new message to a stream. If the AckPolicy is not NONE and a
// deadline is provided, this will synchronously block until the ack is
// received. If the ack is not received in time, a DeadlineExceeded status code
// is returned. A FailedPrecondition status code is returned if the partition is
// readonly.
func (a *apiServer) Publish(ctx context.Context, req *client.PublishRequest) (
	*client.PublishResponse, error) {

	// TODO: Deprecate in favor of PublishAsync and log a warning.
	a.logger.Debugf("api: Publish [stream=%s, partition=%d]", req.Stream, req.Partition)

	// Authorize before anything else, like every other handler.
	if err := a.ensureAuthorizationPermission(ctx, req.Stream, "Publish"); err != nil {
		a.logger.Errorf("api: Failed to authorize call on resource: %v", err)
		return nil, err
	}
	if e := ensureNotReservedStream(req.Stream); e != nil {
		a.logger.Errorf("api: Failed to publish message: %v", e.Message)
		return nil, convertPublishAsyncError(e)
	}
	if req.AckInbox != "" {
		if st := a.ensureSubjectsAllowed([]string{req.AckInbox}, true, ""); st != nil {
			a.logger.Errorf("api: Failed to publish message: ack inbox: %v", st.Message())
			return nil, st.Err()
		}
	}

	return a.publishInternal(ctx, req)
}

// publishInternal publishes a message to a stream without client
// authorization or the reserved-stream check. The server uses it for its own
// streams (cursors, activity); client requests go through Publish.
func (a *apiServer) publishInternal(ctx context.Context, req *client.PublishRequest) (
	*client.PublishResponse, error) {

	subject, e := a.getPublishSubject(req)
	if e != nil {
		a.logger.Errorf("api: Failed to publish message: %v", e.Message)
		return nil, convertPublishAsyncError(e)
	}

	if e := a.ensurePublishPreconditions(req); e != nil {
		return nil, convertPublishAsyncError(e)
	}

	if err := a.resumeStream(ctx, req.Stream, req.Partition); err != nil {
		a.logger.Errorf("api: Failed to resume stream: %v", err)
		return nil, err
	}

	if req.AckInbox == "" {
		req.AckInbox = a.getAckInbox()
	}

	var (
		msg = &client.Message{
			Key:           req.Key,
			Value:         req.Value,
			Stream:        req.Stream,
			Subject:       subject,
			Headers:       req.Headers,
			AckInbox:      req.AckInbox,
			CorrelationId: req.CorrelationId,
			AckPolicy:     req.AckPolicy,
			Offset:        req.ExpectedOffset,
		}
		resp = new(client.PublishResponse)
	)

	ack, err := a.publish(ctx, subject, req.AckInbox, req.Partition, req.AckPolicy, msg)
	if err != nil {
		a.logger.Errorf("api: Failed to publish message: %v", err)
		return nil, err
	}

	if ack != nil {
		if e := convertAckError(ack.AckError); e != nil {
			a.logger.Errorf("api: Published message was rejected: %v", e.Message)
			return nil, convertPublishAsyncError(e)
		}
	}

	resp.Ack = ack
	return resp, nil
}

// Asynchronously publish messages to a stream. This returns a stream which
// will yield PublishResponses for messages whose AckPolicy is not NONE.
func (a *apiServer) PublishAsync(stream client.API_PublishAsyncServer) error {
	session := a.newPublishAsyncSession(stream)
	if err := session.dispatchAcks(); err != nil {
		return err
	}
	defer session.close()

	if err := session.publishLoop(); err != nil {
		a.logger.Errorf("api: Failed to publish async message: %v", err)
		return err
	}

	return nil
}

// Publish a Liftbridge message to a NATS subject. If the AckPolicy is not NONE
// and a deadline is provided, this will synchronously block until the first
// ack is received. If an ack is not received in time, a DeadlineExceeded
// status code is returned.
func (a *apiServer) PublishToSubject(ctx context.Context, req *client.PublishToSubjectRequest) (
	*client.PublishToSubjectResponse, error) {
	a.logger.Debugf("api: PublishToSubject [subject=%s]", req.Subject)

	e := a.ensureAuthorizationPermission(ctx, req.Subject, "PublishToSubject")
	if e != nil {
		a.logger.Errorf("api: Failed to authorize call on resource: %v", e)
		return nil, e
	}

	// The subject is the authorized object, so it may be another stream's
	// subject; it may not reach the cluster's internal subjects. A
	// client-chosen ack inbox may not reach those or another stream.
	if st := a.ensureSubjectsAllowed([]string{req.Subject}, false, ""); st != nil {
		a.logger.Errorf("api: Failed to publish message: %v", st.Message())
		return nil, st.Err()
	}
	if req.AckInbox == "" {
		req.AckInbox = a.getAckInbox()
	} else if st := a.ensureSubjectsAllowed([]string{req.AckInbox}, true, ""); st != nil {
		a.logger.Errorf("api: Failed to publish message: ack inbox: %v", st.Message())
		return nil, st.Err()
	}

	var (
		msg = &client.Message{
			Key:           req.Key,
			Value:         req.Value,
			Subject:       req.Subject,
			Headers:       req.Headers,
			AckInbox:      req.AckInbox,
			CorrelationId: req.CorrelationId,
			AckPolicy:     req.AckPolicy,
		}
		resp = new(client.PublishToSubjectResponse)
	)

	ack, err := a.publish(ctx, req.Subject, req.AckInbox, 0, req.AckPolicy, msg)
	if err != nil {
		a.logger.Errorf("api: Failed to publish message: %v", err)
		return nil, err
	}

	resp.Ack = ack
	return resp, nil
}

// SetCursor stores a cursor position for a particular stream partition which
// is uniquely identified by an opaque string.
//
// NOTE: This is a beta endpoint and is subject to change. It is not included
// as part of Liftbridge's semantic versioning scheme.
func (a *apiServer) SetCursor(ctx context.Context, req *client.SetCursorRequest) (
	*client.SetCursorResponse, error) {
	a.logger.Debugf("api: SetCursor [stream=%s, partition=%d, cursorId=%s, offset=%d]",
		req.Stream, req.Partition, req.CursorId, req.Offset)

	if req.Stream == "" {
		return nil, status.Error(codes.InvalidArgument, "No stream provided")
	}
	if req.CursorId == "" {
		return nil, status.Error(codes.InvalidArgument, "No cursorId provided")
	}

	e := a.ensureAuthorizationPermission(ctx, req.Stream, "SetCursor")
	if e == nil {
		e = a.ensureCursorGroupPermission(ctx, req.CursorId)
	}
	if e != nil {
		a.logger.Errorf("api: Failed to authorize call on resource: %v", e)
		return nil, e
	}

	if status := a.cursors.SetCursor(ctx, req.Stream, req.CursorId, req.Partition, req.Offset); status != nil {
		return nil, status.Err()
	}
	return new(client.SetCursorResponse), nil
}

// FetchCursor retrieves a partition cursor position.
//
// NOTE: This is a beta endpoint and is subject to change. It is not included
// as part of Liftbridge's semantic versioning scheme.
func (a *apiServer) FetchCursor(ctx context.Context, req *client.FetchCursorRequest) (
	*client.FetchCursorResponse, error) {
	a.logger.Debugf("api: FetchCursor [stream=%s, partition=%d, cursorId=%s]",
		req.Stream, req.Partition, req.CursorId)

	if req.Stream == "" {
		return nil, status.Error(codes.InvalidArgument, "No stream provided")
	}
	if req.CursorId == "" {
		return nil, status.Error(codes.InvalidArgument, "No cursorId provided")
	}

	e := a.ensureAuthorizationPermission(ctx, req.Stream, "FetchCursor")
	if e == nil {
		e = a.ensureCursorGroupPermission(ctx, req.CursorId)
	}
	if e != nil {
		a.logger.Errorf("api: Failed to authorize call on resource: %v", e)
		return nil, e
	}

	offset, status := a.cursors.GetCursor(ctx, req.Stream, req.CursorId, req.Partition)
	if status != nil {
		return nil, status.Err()
	}
	return &client.FetchCursorResponse{Offset: offset}, nil
}

// JoinConsumerGroup adds a consumer to a consumer group. If the group does not
// exist, it will create it first.
//
// NOTE: This is a beta endpoint and is subject to change. It is not included
// as part of Liftbridge's semantic versioning scheme.
func (a *apiServer) JoinConsumerGroup(ctx context.Context, req *client.JoinConsumerGroupRequest) (
	*client.JoinConsumerGroupResponse, error) {
	a.logger.Debugf("api: JoinConsumerGroup [groupId=%s, consumerId=%s, streams=%v]",
		req.GroupId, req.ConsumerId, req.Streams)

	if req.GroupId == "" {
		a.logger.Errorf("api: Failed to join consumer group: groupId cannot be empty")
		return nil, status.Error(codes.InvalidArgument, "No groupId provided")
	}
	if req.ConsumerId == "" {
		a.logger.Errorf("api: Failed to join consumer group: consumerId cannot be empty")
		return nil, status.Error(codes.InvalidArgument, "No consumerId provided")
	}
	if len(req.Streams) == 0 {
		a.logger.Errorf("api: Failed to join consumer group: streams cannot be empty")
		return nil, status.Error(codes.InvalidArgument, "No streams provided")
	}

	// Members are only assigned partitions of the streams they list, so a
	// member must be able to read every one of them.
	e := a.ensureGroupPermission(ctx, req.GroupId)
	for _, stream := range req.Streams {
		if e != nil {
			break
		}
		e = a.ensureAuthorizationPermission(ctx, stream, "Subscribe")
	}
	if e != nil {
		a.logger.Errorf("api: Failed to authorize call on resource: %v", e)
		return nil, e
	}

	coordinator, epoch, status := a.metadata.JoinConsumerGroup(ctx, &proto.JoinConsumerGroupOp{
		GroupId:    req.GroupId,
		ConsumerId: req.ConsumerId,
		Streams:    req.Streams,
	})
	if status != nil {
		a.logger.Errorf("api: Failed to join consumer group: %v", status.Err())
		return nil, status.Err()
	}
	return &client.JoinConsumerGroupResponse{
		Coordinator:        coordinator,
		Epoch:              epoch,
		ConsumerTimeout:    int64(a.config.Groups.ConsumerTimeout),
		CoordinatorTimeout: int64(a.config.Groups.CoordinatorTimeout),
	}, nil
}

// LeaveConsumerGroup removes a consumer from a consumer group.
//
// NOTE: This is a beta endpoint and is subject to change. It is not included
// as part of Liftbridge's semantic versioning scheme.
func (a *apiServer) LeaveConsumerGroup(ctx context.Context, req *client.LeaveConsumerGroupRequest) (
	*client.LeaveConsumerGroupResponse, error) {
	a.logger.Debugf("api: LeaveConsumerGroup [groupId=%s, consumerId=%s]",
		req.GroupId, req.ConsumerId)

	if req.GroupId == "" {
		a.logger.Errorf("api: Failed to leave consumer group: groupId cannot be empty")
		return nil, status.Error(codes.InvalidArgument, "No groupId provided")
	}
	if req.ConsumerId == "" {
		a.logger.Errorf("api: Failed to leave consumer group: consumerId cannot be empty")
		return nil, status.Error(codes.InvalidArgument, "No consumerId provided")
	}

	if e := a.ensureGroupPermission(ctx, req.GroupId); e != nil {
		a.logger.Errorf("api: Failed to authorize call on resource: %v", e)
		return nil, e
	}

	status := a.metadata.LeaveConsumerGroup(ctx, &proto.LeaveConsumerGroupOp{
		GroupId:    req.GroupId,
		ConsumerId: req.ConsumerId,
	})
	if status != nil {
		a.logger.Errorf("api: Failed to leave consumer group: %v", status.Err())
		return nil, status.Err()
	}
	return &client.LeaveConsumerGroupResponse{}, nil
}

// FetchConsumerGroupAssignments retrieves the partition assignments for a
// consumer. This also acts as a heartbeat for the consumer so that the
// coordinator keeps the consumer active in the group.
//
// NOTE: This is a beta endpoint and is subject to change. It is not included
// as part of Liftbridge's semantic versioning scheme.
func (a *apiServer) FetchConsumerGroupAssignments(ctx context.Context, req *client.FetchConsumerGroupAssignmentsRequest) (
	*client.FetchConsumerGroupAssignmentsResponse, error) {
	a.logger.Debugf("api: FetchConsumerGroupAssignments [groupId=%s, consumerId=%s, epoch=%d]",
		req.GroupId, req.ConsumerId, req.Epoch)

	if req.GroupId == "" {
		return nil, status.Error(codes.InvalidArgument, "No groupId provided")
	}
	if req.ConsumerId == "" {
		return nil, status.Error(codes.InvalidArgument, "No consumerId provided")
	}

	if e := a.ensureGroupPermission(ctx, req.GroupId); e != nil {
		a.logger.Errorf("api: Failed to authorize call on resource: %v", e)
		return nil, e
	}

	assignments, epoch, err := a.metadata.GetConsumerGroupAssignments(
		req.GroupId, req.ConsumerId, req.Epoch)
	if err != nil {
		code := codes.Unknown
		if err == ErrConsumerGroupNotFound {
			code = codes.NotFound
		} else if err == ErrConsumerNotMember || err == ErrBrokerNotCoordinator || err == ErrGroupEpoch {
			code = codes.FailedPrecondition
		}
		return nil, status.Error(code, err.Error())
	}

	partitionAssignments := make([]*client.PartitionAssignment, 0, len(assignments))
	for stream, partitions := range assignments {
		partitionAssignments = append(partitionAssignments, &client.PartitionAssignment{
			Stream:     stream,
			Partitions: partitions,
		})
	}
	return &client.FetchConsumerGroupAssignmentsResponse{
		Epoch:       epoch,
		Assignments: partitionAssignments,
	}, nil
}

// ReportConsumerGroupCoordinator reports a consumer group coordinator as
// failed. If a majority of the group's members report the coordinator within a
// bounded period, the cluster will select a new coordinator.
//
// NOTE: This is a beta endpoint and is subject to change. It is not included
// as part of Liftbridge's semantic versioning scheme.
func (a *apiServer) ReportConsumerGroupCoordinator(ctx context.Context, req *client.ReportConsumerGroupCoordinatorRequest) (
	*client.ReportConsumerGroupCoordinatorResponse, error) {
	a.logger.Debugf("api: ReportConsumerGroupCoordinator [groupId=%s, consumerId=%s, coordinator=%s, epoch=%d]",
		req.GroupId, req.ConsumerId, req.Coordinator, req.Epoch)

	if req.GroupId == "" {
		return nil, status.Error(codes.InvalidArgument, "No groupId provided")
	}
	if req.ConsumerId == "" {
		return nil, status.Error(codes.InvalidArgument, "No consumerId provided")
	}
	if req.Coordinator == "" {
		return nil, status.Error(codes.InvalidArgument, "No coordinator provided")
	}

	if e := a.ensureGroupPermission(ctx, req.GroupId); e != nil {
		a.logger.Errorf("api: Failed to authorize call on resource: %v", e)
		return nil, e
	}

	status := a.metadata.ReportGroupCoordinator(ctx, &proto.ReportConsumerGroupCoordinatorOp{
		GroupId:     req.GroupId,
		ConsumerId:  req.ConsumerId,
		Coordinator: req.Coordinator,
		Epoch:       req.Epoch,
	})
	if status != nil {
		return nil, status.Err()
	}
	return new(client.ReportConsumerGroupCoordinatorResponse), nil
}

// isValidSubject indicates if the string is a valid NATS subject.
func isValidSubject(subj string) bool {
	if strings.ContainsAny(subj, " \t\r\n") {
		return false
	}
	tokens := strings.Split(subj, ".")
	for _, t := range tokens {
		if len(t) == 0 {
			return false
		}
	}
	return true
}

// ensureAuthorizationPermission checks that the client may call apiMethod on
// the resource (a stream name, "*", or a group object from groupAuthzObject).
// It returns a gRPC status error: PermissionDenied when the policy denies the
// call, Unauthenticated when the client has no identity, Internal when the
// policy can't be evaluated.
func (a *apiServer) ensureAuthorizationPermission(ctx context.Context, resource, apiMethod string) error {
	if !a.config.TLSClientAuthz {
		return nil
	}
	clientID, _ := ctx.Value("clientID").(string)
	if clientID == "" {
		return status.Error(codes.Unauthenticated, "api: Failed to retrieve client ID")
	}

	ok, err := a.enforcePolicy(clientID, resource, apiMethod)
	if err != nil {
		a.logger.Errorf("api: Failed to enforce policy: %v", err)
		return status.Error(codes.Internal, "api: Failed to enforce authorization policy")
	}
	if !ok {
		return status.Error(codes.PermissionDenied,
			fmt.Sprintf("The client is not authorized to call %s on resource %s", apiMethod, resource))
	}
	return nil
}

// groupAuthzAction is the policy action for every consumer-group operation:
// joining, leaving, fetching assignments, reporting the coordinator,
// subscribing as a member, and the group's cursors. Consumer ids aren't bound
// to client identities, so these are equally powerful and one action covers
// them (authorization is per group, not per member).
const groupAuthzAction = "ConsumerGroup"

// groupCursorPrefix is the cursor id prefix consumer groups use for their
// committed positions (go-liftbridge: "__group:<groupId>").
const groupCursorPrefix = "__group:"

// groupAuthzObject is the policy object for a consumer group. The prefix keeps
// groups apart from streams in the policy namespace.
func groupAuthzObject(groupID string) string {
	return "group:" + groupID
}

// ensureGroupPermission checks the ConsumerGroup action on the group.
func (a *apiServer) ensureGroupPermission(ctx context.Context, groupID string) error {
	return a.ensureAuthorizationPermission(ctx, groupAuthzObject(groupID), groupAuthzAction)
}

// ensureSubscribePermission checks Subscribe on the stream and, for a
// consumer-group subscription, the group permission: being allowed to read a
// stream doesn't make a client a member of someone else's group.
func (a *apiServer) ensureSubscribePermission(ctx context.Context, req *client.SubscribeRequest) error {
	if err := a.ensureAuthorizationPermission(ctx, req.Stream, "Subscribe"); err != nil {
		return err
	}
	if req.Consumer != nil && req.Consumer.GroupId != "" {
		return a.ensureGroupPermission(ctx, req.Consumer.GroupId)
	}
	return nil
}

// ensureCursorGroupPermission checks the group permission when the cursor id is
// a consumer group's committed position.
func (a *apiServer) ensureCursorGroupPermission(ctx context.Context, cursorID string) error {
	if !strings.HasPrefix(cursorID, groupCursorPrefix) {
		return nil
	}
	return a.ensureGroupPermission(ctx, strings.TrimPrefix(cursorID, groupCursorPrefix))
}

// streamSubjects returns the NATS subjects a stream's partitions use: the
// stream subject for partition 0 and "<subject>.<n>" for the others.
func streamSubjects(subject string, partitions int32) []string {
	if partitions < 1 {
		partitions = 1
	}
	subjects := make([]string, 0, partitions)
	subjects = append(subjects, subject)
	for i := int32(1); i < partitions; i++ {
		subjects = append(subjects, fmt.Sprintf("%s.%d", subject, i))
	}
	return subjects
}

// ensureSubjectsAllowed rejects client-chosen NATS subjects (stream subjects,
// ack inboxes, PublishToSubject subjects) that would reach data the client
// isn't authorized for. A subject may never match the cluster's internal
// subjects (<namespace>.>: Raft, replication, acks, cursors, activity). With
// authorization enabled and checkStreams set, subjects must also be literal
// and not used by an existing stream: permissions are per stream name, so a
// subject shared with, or capturing, another stream would read and write that
// stream's messages. ownStream, if set, is the stream being created: its own
// subjects don't count, so creating an existing stream still returns
// AlreadyExists.
func (a *apiServer) ensureSubjectsAllowed(subjects []string, checkStreams bool, ownStream string) *status.Status {
	namespace := a.config.Clustering.Namespace
	internal := namespace + ".>"
	for _, subject := range subjects {
		if subject == namespace || gnatsd.SubjectsCollide(subject, internal) {
			return status.New(codes.InvalidArgument,
				fmt.Sprintf("Subject %s overlaps the cluster's internal subjects", subject))
		}
	}
	if !a.config.TLSClientAuthz || !checkStreams {
		return nil
	}
	for _, subject := range subjects {
		if !gnatsd.IsValidLiteralSubject(subject) {
			return status.New(codes.InvalidArgument,
				fmt.Sprintf("Subject %s has wildcards, which aren't allowed with authorization enabled", subject))
		}
	}
	for _, stream := range a.metadata.GetStreams() {
		if stream.GetName() == ownStream {
			continue
		}
		for _, existing := range streamSubjects(stream.GetSubject(), int32(len(stream.GetPartitions()))) {
			for _, subject := range subjects {
				if gnatsd.SubjectsCollide(subject, existing) {
					return status.New(codes.InvalidArgument,
						fmt.Sprintf("Subject %s is used by another stream", subject))
				}
			}
		}
	}
	return nil
}

// ensureNotReservedStream rejects client publishes to the server's own streams
// (cursors, activity); the server writes them through publishInternal.
func ensureNotReservedStream(stream string) *client.PublishAsyncError {
	if isReservedStream(stream) {
		return &client.PublishAsyncError{
			Code:    client.PublishAsyncError_BAD_REQUEST,
			Message: fmt.Sprintf("stream is reserved: %s", stream),
		}
	}
	return nil
}

func (a *apiServer) ensureCreateStreamPrecondition(req *client.CreateStreamRequest) *status.Status {
	// Verify if an encrypted stream is requested, the
	// LIFTBRIDGE_ENCRYPTION_KEY is correctly set.
	if req.Encryption != nil && req.Encryption.Value {
		_, err := encryption.NewLocalEncryptionHandler()
		if err != nil {
			errorMessage := fmt.Sprintf("%s: %s",
				"Failed on preconditions for stream's encryption handler",
				err.Error())
			return status.New(codes.FailedPrecondition, errorMessage)
		}

	}

	return nil
}

func (a *apiServer) ensurePublishPreconditions(req *client.PublishRequest) *client.PublishAsyncError {
	name := req.Stream
	partitionID := req.Partition

	stream := a.metadata.GetStream(name)

	// Verify stream exists
	if stream == nil {
		return &client.PublishAsyncError{
			Code:    client.PublishAsyncError_NOT_FOUND,
			Message: fmt.Sprintf("no such stream: %s", name),
		}
	}

	// Verify partition exists
	partition := stream.GetPartition(partitionID)
	if partition == nil {
		return &client.PublishAsyncError{
			Code:    client.PublishAsyncError_NOT_FOUND,
			Message: fmt.Sprintf("no such partition: %d", partitionID),
		}
	}

	// Verify stream is not read only
	if partition.IsReadonly() {
		return &client.PublishAsyncError{
			Code:    client.PublishAsyncError_READONLY,
			Message: fmt.Sprintf("readonly partition: %d", partitionID),
		}
	}

	// Verify AckPolicy is set for streams with Optimistic Concurrency Control
	if partition.log.IsConcurrencyControlEnabled() && req.AckPolicy == client.AckPolicy_NONE {
		return &client.PublishAsyncError{
			Code:    client.PublishAsyncError_BAD_REQUEST,
			Message: "stream with concurrency control must have AckPolicy set",
		}
	}
	return nil
}

func (a *apiServer) resumeStream(ctx context.Context, streamName string, partitionID int32) error {
	stream := a.metadata.GetStream(streamName)
	if stream == nil {
		return status.Error(codes.NotFound, fmt.Sprintf("No such stream: %s", streamName))
	}
	var toResume []int32
	if stream.GetResumeAll() {
		// If ResumeAll is enabled, resume any paused partitions in the stream.
		partitions := stream.GetPartitions()
		toResume = make([]int32, 0, len(partitions))
		for _, partition := range partitions {
			if !partition.IsPaused() {
				continue
			}
			toResume = append(toResume, partition.Id)
		}
	} else {
		// Otherwise just resume the partition being published to if it's
		// paused.
		partition := stream.GetPartition(partitionID)
		if partition == nil {
			return status.Error(codes.NotFound, fmt.Sprintf("No such partition: %d", partitionID))
		}
		if partition.IsPaused() {
			toResume = []int32{partition.Id}
		}
	}

	if len(toResume) == 0 {
		return nil
	}

	req := &proto.ResumeStreamOp{
		Stream:     stream.GetName(),
		Partitions: toResume,
	}
	if e := a.metadata.ResumeStream(ctx, req); e != nil {
		return e.Err()
	}

	// Reset the ResumeAll flag on the stream.
	stream.SetResumeAll(false)
	return nil
}

func (a *apiServer) getPublishSubject(req *client.PublishRequest) (string, *client.PublishAsyncError) {
	if req.Stream == "" {
		return "", &client.PublishAsyncError{
			Code:    client.PublishAsyncError_BAD_REQUEST,
			Message: "no stream provided",
		}
	}
	stream := a.metadata.GetStream(req.Stream)
	if stream == nil {
		return "", &client.PublishAsyncError{
			Code:    client.PublishAsyncError_NOT_FOUND,
			Message: fmt.Sprintf("no such stream: %s", req.Stream),
		}
	}
	subject := stream.GetSubject()
	if req.Partition > 0 {
		subject = fmt.Sprintf("%s.%d", subject, req.Partition)
	}
	return subject, nil
}

// publish publishes a message on subject. For a stream message (msg.Stream
// set), partitionID is its partition, used to wait for a new leader's
// subscription (waitForLeaderInterest).
func (a *apiServer) publish(ctx context.Context, subject, ackInbox string, partitionID int32,
	ackPolicy client.AckPolicy, msg *client.Message) (*client.Ack, error) {

	buf, err := proto.MarshalPublish(msg)
	if err != nil {
		return nil, errors.Wrap(err, "failed to marshal message")
	}

	// If AckPolicy is NONE or a timeout isn't specified, then we will fire and
	// forget.
	if msg.Stream != "" {
		a.waitForLeaderInterest(ctx, msg.Stream, partitionID, subject)
	}
	_, hasDeadline := ctx.Deadline()
	if ackPolicy == client.AckPolicy_NONE || !hasDeadline {
		if err := a.ncPublishes.Publish(subject, buf); err != nil {
			return nil, errors.Wrap(err, "failed to publish to NATS")
		}
		return nil, nil
	}

	// Otherwise we need to publish and wait for the ack.
	return a.publishSync(ctx, subject, ackInbox, buf)
}

func (a *apiServer) publishSync(ctx context.Context, subject,
	ackInbox string, msg []byte) (*client.Ack, error) {

	sub, err := a.ncPublishes.SubscribeSync(ackInbox)
	if err != nil {
		return nil, errors.Wrap(err, "failed to subscribe to ack inbox")
	}
	if err := sub.AutoUnsubscribe(1); err != nil {
		return nil, errors.Wrap(err, "failed to auto unsubscribe from ack inbox")
	}

	if err := a.ncPublishes.Publish(subject, msg); err != nil {
		return nil, errors.Wrap(err, "failed to publish to NATS")
	}

	ackMsg, err := sub.NextMsgWithContext(ctx)
	if err != nil {
		if err == nats.ErrTimeout {
			err = status.Error(codes.DeadlineExceeded, err.Error())
		}
		return nil, err
	}

	ack, err := proto.UnmarshalAck(ackMsg.Data)
	if err != nil {
		return nil, errors.Wrap(err, "Invalid ack for publish")
	}
	return ack, nil
}

// subscribe sets up a subscription on the given partition and begins sending
// messages on the returned channel. The subscription will run until the cancel
// channel is closed, the context is canceled, or an error is returned
// asynchronously on the status channel.
func (a *apiServer) subscribe(ctx context.Context, partition *partition,
	req *client.SubscribeRequest) (*subscription, *status.Status) {

	if req.Resume {
		if err := a.resumeStream(ctx, req.Stream, req.Partition); err != nil {
			return nil, status.New(
				codes.Internal, fmt.Sprintf("Failed to resume stream: %v", err))
		}

		// Resuming a partition creates a new one, so we have to get a pointer
		// to it.
		partition = a.metadata.GetPartition(req.Stream, req.Partition)
		if partition == nil {
			a.logger.Errorf("api: Failed to subscribe to partition "+
				"[stream=%s, partition=%d]: no such partition",
				req.Stream, req.Partition)
			return nil, status.New(codes.NotFound, "No such partition")
		}
	}

	return partition.Subscribe(ctx, req)
}

func getStreamConfig(req *client.CreateStreamRequest) *proto.StreamConfig {
	config := new(proto.StreamConfig)
	if req.RetentionMaxAge != nil {
		config.RetentionMaxAge = &proto.NullableInt64{Value: req.RetentionMaxAge.Value}
	}
	if req.CleanerInterval != nil {
		config.CleanerInterval = &proto.NullableInt64{Value: req.CleanerInterval.Value}
	}
	if req.SegmentMaxBytes != nil {
		config.SegmentMaxBytes = &proto.NullableInt64{Value: req.SegmentMaxBytes.Value}
	}
	if req.SegmentMaxAge != nil {
		config.SegmentMaxAge = &proto.NullableInt64{Value: req.SegmentMaxAge.Value}
	}
	if req.CompactMaxGoroutines != nil {
		config.CompactMaxGoroutines = &proto.NullableInt32{Value: req.CompactMaxGoroutines.Value}
	}
	if req.RetentionMaxBytes != nil {
		config.RetentionMaxBytes = &proto.NullableInt64{Value: req.RetentionMaxBytes.Value}
	}
	if req.RetentionMaxMessages != nil {
		config.RetentionMaxMessages = &proto.NullableInt64{Value: req.RetentionMaxMessages.Value}
	}
	if req.CompactEnabled != nil {
		config.CompactEnabled = &proto.NullableBool{Value: req.CompactEnabled.Value}
	}
	if req.AutoPauseTime != nil {
		config.AutoPauseTime = &proto.NullableInt64{Value: req.AutoPauseTime.Value}
	}
	if req.AutoPauseDisableIfSubscribers != nil {
		config.AutoPauseDisableIfSubscribers = &proto.NullableBool{Value: req.AutoPauseDisableIfSubscribers.Value}
	}
	if req.MinIsr != nil {
		config.MinIsr = &proto.NullableInt32{Value: req.MinIsr.Value}
	}
	if req.OptimisticConcurrencyControl != nil {
		config.OptimisticConcurrencyControl = &proto.NullableBool{Value: req.OptimisticConcurrencyControl.Value}
	}
	if req.Encryption != nil {
		config.Encryption = &proto.NullableBool{Value: req.Encryption.Value}
	}

	return config
}

func convertPublishAsyncError(err *client.PublishAsyncError) error {
	if err == nil {
		return nil
	}
	var code codes.Code
	switch err.Code {
	case client.PublishAsyncError_NOT_FOUND:
		code = codes.NotFound
	case client.PublishAsyncError_BAD_REQUEST:
		code = codes.InvalidArgument
	case client.PublishAsyncError_READONLY:
		code = codes.FailedPrecondition
	case client.PublishAsyncError_ENCRYPTION_FAILED:
		code = codes.Internal
	case client.PublishAsyncError_UNKNOWN:
		fallthrough
	default:
		code = codes.Unknown
	}

	return status.Error(code, err.Message)
}

func convertAckError(ackError client.Ack_Error) *client.PublishAsyncError {
	var (
		code    client.PublishAsyncError_Code
		message string
	)
	switch ackError {
	case client.Ack_OK:
		return nil
	case client.Ack_INCORRECT_OFFSET:
		code = client.PublishAsyncError_INCORRECT_OFFSET
		message = "incorrect expected offset"
	case client.Ack_TOO_LARGE:
		code = client.PublishAsyncError_BAD_REQUEST
		message = "message exceeds max replication size"
	case client.Ack_ENCRYPTION:
		code = client.PublishAsyncError_ENCRYPTION_FAILED
		message = "encryption failed on partition"
	default:
		code = client.PublishAsyncError_UNKNOWN
		message = "unknown error"
	}
	return &client.PublishAsyncError{
		Code:    code,
		Message: message,
	}
}

// publishAsyncSession maintains state for long-lived PublishAsync RPCs.
type publishAsyncSession struct {
	*apiServer
	mu       sync.Mutex
	inflight int32
	stream   client.API_PublishAsyncServer
	ackInbox string
	sub      *nats.Subscription
}

func (a *apiServer) newPublishAsyncSession(stream client.API_PublishAsyncServer) *publishAsyncSession {
	return &publishAsyncSession{
		apiServer: a,
		stream:    stream,
		ackInbox:  a.getAckInbox(),
	}
}

// dispatchAcks sets up a subscription on the ack inbox to dispatch acks for
// published messages back to the client.
func (p *publishAsyncSession) dispatchAcks() error {
	sub, err := p.ncPublishes.Subscribe(p.ackInbox, func(m *nats.Msg) {
		ack, err := proto.UnmarshalAck(m.Data)
		if err != nil {
			p.logger.Errorf("api: Invalid ack received on ack inbox: %v", err)
			return
		}
		p.mu.Lock()
		p.inflight--
		if p.inflight < 0 {
			p.inflight = 0
		}
		p.mu.Unlock()

		if e := convertAckError(ack.AckError); e != nil {
			p.logger.Errorf("api: Published async message was rejected: %v", e.Message)
			p.sendPublishAsyncError(ack.CorrelationId, e)
			return
		}

		if err := p.stream.Send(&client.PublishResponse{CorrelationId: ack.CorrelationId, Ack: ack}); err != nil {
			p.logger.Errorf("api: Failed to send PublishAsync response: %v", err)
		}
	})
	if err != nil {
		return err
	}
	sub.SetPendingLimits(-1, -1)
	p.sub = sub
	return nil
}

// publishLoop is a long-lived loop that receives messages from the client and
// publishes them. It returns nil on completion or an error which is terminal.
// If the client closes the stream, this will attempt to wait for remaining
// acks for any in-flight messages before ending the session.
func (p *publishAsyncSession) publishLoop() error {
	for {
		req, err := p.stream.Recv()
		if err != nil {
			if err == io.EOF || status.Code(err) == codes.Canceled {
				p.waitForInflight()
				return nil
			}
			return err
		}

		err = p.ensureAuthorizationPermission(p.stream.Context(), req.Stream, "Publish")
		if err != nil {
			p.logger.Errorf("api: Failed to authorize call on resource: %v", err)
			permissionDeniedAsyncError := &client.PublishAsyncError{
				Code:    client.PublishAsyncError_PERMISSION_DENIED,
				Message: status.Convert(err).Message(),
			}
			p.sendPublishAsyncError(req.CorrelationId, permissionDeniedAsyncError)
			continue
		}

		if e := ensureNotReservedStream(req.Stream); e != nil {
			p.logger.Errorf("api: Failed to publish async message: %v", e.Message)
			p.sendPublishAsyncError(req.CorrelationId, e)
			continue
		}

		if e := p.ensurePublishPreconditions(req); e != nil {
			p.logger.Errorf("api: Failed to publish async message: %v", e.Message)
			p.sendPublishAsyncError(req.CorrelationId, e)
			continue
		}

		req.AckInbox = p.ackInbox

		p.logger.Debugf("api: PublishAsync [stream=%s, partition=%d]", req.Stream, req.Partition)

		subject, e := p.getPublishSubject(req)
		if e != nil {
			p.logger.Errorf("api: Failed to publish async message: %v", e.Message)
			p.sendPublishAsyncError(req.CorrelationId, e)
			continue
		}
		if err := p.resumeStream(p.stream.Context(), req.Stream, req.Partition); err != nil {
			err = errors.Wrap(err, "failed to resume stream")
			p.logger.Errorf("api: Failed to publish async message: %v", err)
			p.sendPublishAsyncError(req.CorrelationId, &client.PublishAsyncError{
				Code:    client.PublishAsyncError_INTERNAL,
				Message: err.Error(),
			})
			continue
		}
		msg, err := proto.MarshalPublish(&client.Message{
			Key:           req.Key,
			Value:         req.Value,
			Stream:        req.Stream,
			Subject:       subject,
			Headers:       req.Headers,
			AckInbox:      req.AckInbox,
			CorrelationId: req.CorrelationId,
			AckPolicy:     req.AckPolicy,
			Offset:        req.ExpectedOffset,
		})
		if err != nil {
			err = errors.Wrap(err, "failed to marshal message")
			p.logger.Errorf("api: Failed to publish async message: %v", err)
			p.sendPublishAsyncError(req.CorrelationId, &client.PublishAsyncError{
				Code:    client.PublishAsyncError_INTERNAL,
				Message: err.Error(),
			})
			continue
		}
		p.waitForLeaderInterest(p.stream.Context(), req.Stream, req.Partition, subject)
		if err := p.ncPublishes.Publish(subject, msg); err != nil {
			err = errors.Wrap(err, "failed to publish to NATS")
			p.logger.Errorf("api: Failed to publish async message: %v", err)
			p.sendPublishAsyncError(req.CorrelationId, &client.PublishAsyncError{
				Code:    client.PublishAsyncError_INTERNAL,
				Message: err.Error(),
			})
		}

		// Increment in-flight count if we're expecting an ack.
		if req.AckPolicy != client.AckPolicy_NONE {
			p.mu.Lock()
			p.inflight++
			p.mu.Unlock()
		}
	}
}

// sendPublishAsyncError sends a PublishResponse containing an error back to
// the client.
func (p *publishAsyncSession) sendPublishAsyncError(correlationID string, err *client.PublishAsyncError) {
	resp := &client.PublishResponse{
		CorrelationId: correlationID,
		// Set an Ack with an empty correlation id so we don't break older
		// clients that are unaware of AsyncError. TODO (2.0.0): Remove when
		// clients are expected to check for AsyncError.
		Ack:        &client.Ack{CorrelationId: ""},
		AsyncError: err,
	}
	if err := p.stream.Send(resp); err != nil {
		p.logger.Errorf("api: Failed to send PublishAsync error response: %v", err)
	}
}

// waitForInflight attempts to wait for remaining acks for any in-flight
// messages.
func (p *publishAsyncSession) waitForInflight() {
	deadline := time.Now().Add(asyncAckTimeout)
	for time.Now().Before(deadline) {
		p.mu.Lock()
		inflight := p.inflight
		p.mu.Unlock()
		if inflight == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (p *publishAsyncSession) close() {
	if p.sub != nil {
		p.sub.Unsubscribe()
	}
}

// isReservedStream indicates if the provided stream name is a reserved stream.
func isReservedStream(stream string) bool {
	for _, reserved := range reservedStreams {
		if stream == reserved {
			return true
		}
	}
	return false
}
