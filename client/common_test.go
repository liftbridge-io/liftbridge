package liftbridge

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"time"

	proto "github.com/liftbridge-io/liftbridge/client/v3/api"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	gproto "google.golang.org/protobuf/proto"
)

// Used by both testing.B and testing.T so need to use
// a common interface: tLogger
type tLogger interface {
	Fatalf(format string, args ...interface{})
	Errorf(format string, args ...interface{})
}

func stackFatalf(t tLogger, f string, args ...interface{}) {
	lines := make([]string, 0, 32)
	msg := fmt.Sprintf(f, args...)
	lines = append(lines, msg)

	// Generate the Stack of callers:
	for i := 1; true; i++ {
		_, file, line, ok := runtime.Caller(i)
		if !ok {
			break
		}
		msg := fmt.Sprintf("%d - %s:%d", i, file, line)
		lines = append(lines, msg)
	}

	t.Fatalf("%s", strings.Join(lines, "\n"))
}

type mockServer struct {
	*grpc.Server
	*mockAPI
	listener net.Listener
	stopped  chan struct{}
}

func newMockServer() *mockServer {
	// Accept the client's keepalive pings, as Liftbridge servers do.
	server := grpc.NewServer(grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
		MinTime:             5 * time.Second,
		PermitWithoutStream: true,
	}))
	api := newMockAPI()
	proto.RegisterAPIServer(server, api)
	return &mockServer{
		Server:  server,
		mockAPI: api,
		stopped: make(chan struct{}),
	}
}

func (m *mockServer) Start(t require.TestingT) int {
	return m.startOnPort(t, 0)
}

func (m *mockServer) StartOnPort(t require.TestingT, port int) {
	m.startOnPort(t, port)
}

func (m *mockServer) startOnPort(t require.TestingT, port int) int {
	l, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	require.NoError(t, err)
	go func() {
		require.NoError(t, m.Serve(l))
	}()
	m.listener = l

	var (
		addr     = l.Addr()
		deadline = time.Now().Add(5 * time.Second)
		conn     net.Conn
	)
	for time.Now().Before(deadline) {
		conn, err = net.Dial("tcp", addr.String())
		if err == nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if conn == nil {
		require.Fail(t, "Could not establish connection to mock server")
	}
	require.NoError(t, conn.Close())

	return addr.(*net.TCPAddr).Port
}

func (m *mockServer) Stop(t require.TestingT) {
	select {
	case <-m.stopped:
		return
	default:
	}
	close(m.stopped)
	m.Server.Stop()
}

type mockAPI struct {
	proto.UnimplementedAPIServer
	mu                                    sync.Mutex
	createStreamRequests                  []*proto.CreateStreamRequest
	deleteStreamRequests                  []*proto.DeleteStreamRequest
	pauseStreamRequests                   []*proto.PauseStreamRequest
	setStreamReadonlyRequests             []*proto.SetStreamReadonlyRequest
	subscribeRequests                     []*proto.SubscribeRequest
	fetchMetadataRequests                 []*proto.FetchMetadataRequest
	fetchPartitionMetadataRequests        []*proto.FetchPartitionMetadataRequest
	publishAsyncRequests                  []*proto.PublishRequest
	setCursorRequests                     []*proto.SetCursorRequest
	fetchCursorRequests                   []*proto.FetchCursorRequest
	joinConsumerGroupRequests             []*proto.JoinConsumerGroupRequest
	leaveConsumerGroupRequests            []*proto.LeaveConsumerGroupRequest
	fetchConsumerGroupAssignmentsRequests []*proto.FetchConsumerGroupAssignmentsRequest
	responses                             map[string]interface{}
	messages                              []*proto.Message
	createStreamErr                       error
	deleteStreamErr                       error
	pauseStreamErr                        error
	setStreamReadonlyErr                  error
	subscribeErr                          error
	subscribeAsyncErr                     error
	fetchMetadataErr                      error
	publishErr                            error
	publishAsyncErr                       error
	publishToSubjectErr                   error
	setCursorErr                          error
	fetchCursorErr                        error
	joinConsumerGroupErr                  error
	leaveConsumerGroupErr                 error
	fetchConsumerGroupAssignmentsErr      error
	fetchPartitionMetadataErr             error
	// autclearError indicates where the mock API shall clear mock error automatically
	autoClearError bool
	// delayMetadataResponse indicates the FetchMetadata call shall be delayed for few seconds
	// This behavior simulates a server with high work load/ high latency
	delayMetadataResponse bool
	// breakPublishAsync, when closed, ends every PublishAsync stream open at
	// that moment with Unavailable (the server stays up).
	breakPublishAsync chan struct{}
	// subscribeTrailingErr ends each Subscribe with this error after the
	// messages (e.g. the end of a readonly partition).
	subscribeTrailingErr error
	// statefulCursor makes FetchCursor return the last cursor set.
	statefulCursor bool
	lastCursor     *int64
	// leaveDelay delays LeaveConsumerGroup responses.
	leaveDelay time.Duration
}

func newMockAPI() *mockAPI {
	return &mockAPI{
		createStreamRequests:                  []*proto.CreateStreamRequest{},
		deleteStreamRequests:                  []*proto.DeleteStreamRequest{},
		pauseStreamRequests:                   []*proto.PauseStreamRequest{},
		setStreamReadonlyRequests:             []*proto.SetStreamReadonlyRequest{},
		subscribeRequests:                     []*proto.SubscribeRequest{},
		fetchMetadataRequests:                 []*proto.FetchMetadataRequest{},
		fetchPartitionMetadataRequests:        []*proto.FetchPartitionMetadataRequest{},
		publishAsyncRequests:                  []*proto.PublishRequest{},
		setCursorRequests:                     []*proto.SetCursorRequest{},
		fetchCursorRequests:                   []*proto.FetchCursorRequest{},
		joinConsumerGroupRequests:             []*proto.JoinConsumerGroupRequest{},
		leaveConsumerGroupRequests:            []*proto.LeaveConsumerGroupRequest{},
		fetchConsumerGroupAssignmentsRequests: []*proto.FetchConsumerGroupAssignmentsRequest{},
		responses:                             make(map[string]interface{}),
		autoClearError:                        false,
		breakPublishAsync:                     make(chan struct{}),
	}
}

// SetAutoClearError activate auto clearing mock error
func (m *mockAPI) SetAutoClearError() {
	m.mu.Lock()
	m.autoClearError = true
	m.mu.Unlock()
}

// SetDelayMetadataResponse activate delay metadata response mode
func (m *mockAPI) SetDelayMetadataResponse() {
	m.mu.Lock()
	m.delayMetadataResponse = true
	m.mu.Unlock()
}

func (m *mockAPI) SetupMockCreateStreamResponse(response interface{}) {
	m.mu.Lock()
	m.responses["CreateStream"] = response
	m.mu.Unlock()
}

func (m *mockAPI) SetupMockDeleteStreamResponse(responses interface{}) {
	m.mu.Lock()
	m.responses["DeleteStream"] = responses
	m.mu.Unlock()
}

func (m *mockAPI) SetupMockPausetreamResponse(responses interface{}) {
	m.mu.Lock()
	m.responses["PauseStream"] = responses
	m.mu.Unlock()
}

func (m *mockAPI) SetupMockSetStreamReadonlyResponse(response interface{}) {
	m.mu.Lock()
	m.responses["SetStreamReadonly"] = response
	m.mu.Unlock()
}

func (m *mockAPI) SetupMockSubscribeResponse(responses interface{}) {
	m.mu.Lock()
	m.responses["SetSubscribe"] = responses
	m.mu.Unlock()
}

func (m *mockAPI) SetupMockFetchMetadataResponse(response interface{}) {
	m.mu.Lock()
	m.responses["FetchMetadata"] = response
	m.mu.Unlock()
}

func (m *mockAPI) SetupMockFetchPartitionMetadataResponse(response interface{}) {
	m.mu.Lock()
	m.responses["FetchPartitionMetadata"] = response
	m.mu.Unlock()
}
func (m *mockAPI) SetupMockPublishAsyncResponse(responses interface{}) {
	m.mu.Lock()
	m.responses["PublishAsync"] = responses
	m.mu.Unlock()
}

func (m *mockAPI) SetupMockSetCursorResponse(responses interface{}) {
	m.mu.Lock()
	m.responses["SetCursor"] = responses
	m.mu.Unlock()
}

func (m *mockAPI) SetupMockFetchCursorRequestsResponse(responses interface{}) {
	m.mu.Lock()
	m.responses["FetchCursor"] = responses
	m.mu.Unlock()
}

func (m *mockAPI) SetupMockJoinConsumerGroupResponse(responses interface{}) {
	m.mu.Lock()
	m.responses["JoinConsumerGroup"] = responses
	m.mu.Unlock()
}

func (m *mockAPI) SetupMockLeaveConsumerGroupResponse(responses interface{}) {
	m.mu.Lock()
	m.responses["LeaveConsumerGroup"] = responses
	m.mu.Unlock()
}

func (m *mockAPI) SetupMockFetchConsumerGroupAssignmentsResponse(responses interface{}) {
	m.mu.Lock()
	m.responses["FetchConsumerGroupAssignments"] = responses
	m.mu.Unlock()
}

func (m *mockAPI) SetupMockReportConsumerGroupCoordinatorResponse(responses interface{}) {
	m.mu.Lock()
	m.responses["ReportConsumerGroupCoordinator"] = responses
	m.mu.Unlock()
}

func (m *mockAPI) SetupMockCreateStreamError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.createStreamErr = err
}

func (m *mockAPI) SetupMockDeleteStreamError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deleteStreamErr = err
}

func (m *mockAPI) SetupMockPauseStreamError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pauseStreamErr = err
}

func (m *mockAPI) SetupMockSetStreamReadonlyError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.setStreamReadonlyErr = err
}

func (m *mockAPI) SetupMockSubscribeMessages(messages []*proto.Message) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.messages = messages
}

func (m *mockAPI) SetupMockFetchMetadataError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fetchMetadataErr = err
}

func (m *mockAPI) SetupMockFetchPartitionMetadataError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fetchPartitionMetadataErr = err
}
func (m *mockAPI) SetupMockPublishError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.publishErr = err
}

func (m *mockAPI) SetupMockPublishAsyncError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.publishAsyncErr = err
}

func (m *mockAPI) SetupMockLeaveConsumerGroupError(err error) {
	m.mu.Lock()
	m.leaveConsumerGroupErr = err
	m.mu.Unlock()
}

func (m *mockAPI) SetupMockSubscribeError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.subscribeErr = err
}

func (m *mockAPI) SetupMockSubscribeAsyncError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.subscribeAsyncErr = err
}

func (m *mockAPI) SetupMockSetCursorError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.setCursorErr = err
}

func (m *mockAPI) SetupMockFetchCursorError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fetchCursorErr = err
}

func (m *mockAPI) GetCreateStreamRequests() []*proto.CreateStreamRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.createStreamRequests
}

func (m *mockAPI) GetDeleteStreamRequests() []*proto.DeleteStreamRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.deleteStreamRequests
}

func (m *mockAPI) GetPauseStreamRequests() []*proto.PauseStreamRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pauseStreamRequests
}

func (m *mockAPI) GetSetStreamReadonlyRequests() []*proto.SetStreamReadonlyRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.setStreamReadonlyRequests
}

func (m *mockAPI) GetSubscribeRequests() []*proto.SubscribeRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.subscribeRequests
}

func (m *mockAPI) GetPublishAsyncRequests() []*proto.PublishRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.publishAsyncRequests
}

func (m *mockAPI) GetSetCursorRequests() []*proto.SetCursorRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.setCursorRequests
}

func (m *mockAPI) GetFetchCursorRequests() []*proto.FetchCursorRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fetchCursorRequests
}

func (m *mockAPI) GetFetchMetadataRequests() []*proto.FetchMetadataRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fetchMetadataRequests
}

func (m *mockAPI) GetJoinConsumerGroupRequests() []*proto.JoinConsumerGroupRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.joinConsumerGroupRequests
}

func (m *mockAPI) GetLeaveConsumerGroupRequests() []*proto.LeaveConsumerGroupRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.leaveConsumerGroupRequests
}

func (m *mockAPI) CreateStream(ctx context.Context, in *proto.CreateStreamRequest) (*proto.CreateStreamResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.createStreamRequests = append(m.createStreamRequests, in)
	if m.createStreamErr != nil {
		err := m.createStreamErr
		if m.autoClearError {
			m.createStreamErr = nil
		}
		return nil, err
	}
	resp := m.responses["CreateStream"]
	return resp.(*proto.CreateStreamResponse), nil
}

func (m *mockAPI) DeleteStream(ctx context.Context, in *proto.DeleteStreamRequest) (*proto.DeleteStreamResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deleteStreamRequests = append(m.deleteStreamRequests, in)
	if m.deleteStreamErr != nil {
		err := m.deleteStreamErr
		if m.autoClearError {
			m.deleteStreamErr = nil
		}
		return nil, err
	}
	resp := m.responses["DeleteStream"]
	return resp.(*proto.DeleteStreamResponse), nil
}

func (m *mockAPI) PauseStream(ctx context.Context, in *proto.PauseStreamRequest) (*proto.PauseStreamResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pauseStreamRequests = append(m.pauseStreamRequests, in)
	if m.pauseStreamErr != nil {
		err := m.pauseStreamErr
		if m.autoClearError {
			m.pauseStreamErr = nil
		}
		return nil, err
	}
	resp := m.responses["PauseStream"]
	return resp.(*proto.PauseStreamResponse), nil
}

func (m *mockAPI) SetStreamReadonly(ctx context.Context, in *proto.SetStreamReadonlyRequest) (*proto.SetStreamReadonlyResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.setStreamReadonlyRequests = append(m.setStreamReadonlyRequests, in)
	if m.setStreamReadonlyErr != nil {
		err := m.setStreamReadonlyErr
		if m.autoClearError {
			m.setCursorErr = nil
		}
		return nil, err
	}
	resp := m.responses["SetStreamReadonly"]
	return resp.(*proto.SetStreamReadonlyResponse), nil
}

func (m *mockAPI) Subscribe(in *proto.SubscribeRequest, server proto.API_SubscribeServer) error {
	m.mu.Lock()
	m.subscribeRequests = append(m.subscribeRequests, in)
	if m.subscribeErr != nil {
		err := m.subscribeErr
		if m.autoClearError {
			m.subscribeErr = nil
		}
		m.mu.Unlock()
		return err
	}
	server.Send(new(proto.Message))
	if m.subscribeAsyncErr != nil {
		err := m.subscribeAsyncErr
		if m.autoClearError {
			m.subscribeAsyncErr = nil
		}
		m.mu.Unlock()
		return err
	}
	for _, msg := range m.messages {
		server.Send(msg)
	}
	if m.subscribeTrailingErr != nil {
		err := m.subscribeTrailingErr
		m.mu.Unlock()
		return err
	}
	m.mu.Unlock()
	<-server.Context().Done()
	return nil
}

// SetupMockSubscribeTrailingError ends each Subscribe with err after the
// messages.
func (m *mockAPI) SetupMockSubscribeTrailingError(err error) {
	m.mu.Lock()
	m.subscribeTrailingErr = err
	m.mu.Unlock()
}

// SetStatefulCursor makes FetchCursor return the last cursor set.
func (m *mockAPI) SetStatefulCursor() {
	m.mu.Lock()
	m.statefulCursor = true
	m.mu.Unlock()
}

// SetLeaveDelay delays LeaveConsumerGroup responses.
func (m *mockAPI) SetLeaveDelay(d time.Duration) {
	m.mu.Lock()
	m.leaveDelay = d
	m.mu.Unlock()
}

func (m *mockAPI) FetchMetadata(ctx context.Context, in *proto.FetchMetadataRequest) (*proto.FetchMetadataResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fetchMetadataRequests = append(m.fetchMetadataRequests, in)
	if m.fetchMetadataErr != nil {
		err := m.fetchMetadataErr
		if m.autoClearError {
			m.fetchMetadataErr = nil
		}
		if m.delayMetadataResponse {
			// Delay the response to simulate a server with high latency.
			time.Sleep(time.Second)
		}
		return nil, err
	}
	if m.delayMetadataResponse {
		// Delay the response to simulate a server with high latency.
		time.Sleep(time.Second)
	}
	resp, _ := m.responses["FetchMetadata"].(*proto.FetchMetadataResponse)
	if resp == nil {
		resp = &proto.FetchMetadataResponse{}
	}
	return resp, nil
}

func (m *mockAPI) FetchPartitionMetadata(ctx context.Context, in *proto.FetchPartitionMetadataRequest) (*proto.FetchPartitionMetadataResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fetchPartitionMetadataRequests = append(m.fetchPartitionMetadataRequests, in)
	if m.fetchPartitionMetadataErr != nil {
		err := m.fetchPartitionMetadataErr
		if m.autoClearError {
			m.fetchPartitionMetadataErr = nil
		}
		return nil, err
	}
	resp := m.responses["FetchPartitionMetadata"]
	return resp.(*proto.FetchPartitionMetadataResponse), nil
}

func (m *mockAPI) Publish(ctx context.Context, in *proto.PublishRequest) (*proto.PublishResponse, error) {
	panic("Publish is deprecated")
}

func (m *mockAPI) PublishAsync(stream proto.API_PublishAsyncServer) error {
	m.mu.Lock()
	if m.publishAsyncErr != nil {
		err := m.publishAsyncErr
		if m.autoClearError {
			m.publishAsyncErr = nil
		}
		m.mu.Unlock()
		return err
	}
	brk := m.breakPublishAsync
	m.mu.Unlock()

	type recv struct {
		req *proto.PublishRequest
		err error
	}
	reqs := make(chan recv)
	go func() {
		for {
			req, err := stream.Recv()
			select {
			case reqs <- recv{req, err}:
			case <-stream.Context().Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	for {
		var r recv
		select {
		case r = <-reqs:
		case <-brk:
			return status.Error(codes.Unavailable, "publish stream broken by the test")
		case <-stream.Context().Done():
			return nil
		}
		if r.err != nil {
			if r.err == io.EOF || status.Code(r.err) == codes.Canceled {
				return nil
			}
			return r.err
		}
		req := r.req
		m.mu.Lock()
		m.publishAsyncRequests = append(m.publishAsyncRequests, req)
		respIface := m.responses["PublishAsync"]
		m.mu.Unlock()

		if req.AckPolicy != proto.AckPolicy_NONE {
			if respIface == nil {
				continue
			}
			// Answer with a copy: streams run concurrently.
			resp := gproto.Clone(respIface.(*proto.PublishResponse)).(*proto.PublishResponse)
			if resp.Ack != nil {
				resp.Ack.CorrelationId = req.CorrelationId
			}
			resp.CorrelationId = req.CorrelationId
			stream.Send(resp)
		}
	}
}

// BreakPublishAsync ends every open PublishAsync stream with Unavailable;
// streams opened afterwards work.
func (m *mockAPI) BreakPublishAsync() {
	m.mu.Lock()
	brk := m.breakPublishAsync
	m.breakPublishAsync = make(chan struct{})
	m.mu.Unlock()
	if brk != nil {
		close(brk)
	}
}

func (m *mockAPI) SetCursor(ctx context.Context, in *proto.SetCursorRequest) (*proto.SetCursorResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.setCursorRequests = append(m.setCursorRequests, in)
	if m.statefulCursor {
		offset := in.Offset
		m.lastCursor = &offset
	}
	if m.setCursorErr != nil {
		err := m.setCursorErr
		if m.autoClearError {
			m.setCursorErr = nil
		}
		return nil, err
	}
	resp := m.responses["SetCursor"]
	return resp.(*proto.SetCursorResponse), nil
}

func (m *mockAPI) FetchCursor(ctx context.Context, in *proto.FetchCursorRequest) (*proto.FetchCursorResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fetchCursorRequests = append(m.fetchCursorRequests, in)
	if m.fetchCursorErr != nil {
		err := m.fetchCursorErr
		if m.autoClearError {
			m.fetchCursorErr = nil
		}
		return nil, err
	}
	if m.statefulCursor && m.lastCursor != nil {
		return &proto.FetchCursorResponse{Offset: *m.lastCursor}, nil
	}
	resp := m.responses["FetchCursor"]
	return resp.(*proto.FetchCursorResponse), nil
}

func (m *mockAPI) JoinConsumerGroup(ctx context.Context, in *proto.JoinConsumerGroupRequest) (
	*proto.JoinConsumerGroupResponse, error) {

	m.mu.Lock()
	defer m.mu.Unlock()
	m.joinConsumerGroupRequests = append(m.joinConsumerGroupRequests, in)
	if m.joinConsumerGroupErr != nil {
		err := m.joinConsumerGroupErr
		if m.autoClearError {
			m.joinConsumerGroupErr = nil
		}
		return nil, err
	}
	resp := m.responses["JoinConsumerGroup"]
	return resp.(*proto.JoinConsumerGroupResponse), nil
}

func (m *mockAPI) LeaveConsumerGroup(ctx context.Context, in *proto.LeaveConsumerGroupRequest) (
	*proto.LeaveConsumerGroupResponse, error) {

	m.mu.Lock()
	delay := m.leaveDelay
	m.mu.Unlock()
	time.Sleep(delay)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.leaveConsumerGroupRequests = append(m.leaveConsumerGroupRequests, in)
	if m.leaveConsumerGroupErr != nil {
		err := m.leaveConsumerGroupErr
		if m.autoClearError {
			m.leaveConsumerGroupErr = nil
		}
		return nil, err
	}
	resp := m.responses["LeaveConsumerGroup"]
	return resp.(*proto.LeaveConsumerGroupResponse), nil
}

func (m *mockAPI) FetchConsumerGroupAssignments(ctx context.Context,
	in *proto.FetchConsumerGroupAssignmentsRequest) (*proto.FetchConsumerGroupAssignmentsResponse, error) {

	m.mu.Lock()
	defer m.mu.Unlock()
	m.fetchConsumerGroupAssignmentsRequests = append(m.fetchConsumerGroupAssignmentsRequests, in)
	if m.fetchConsumerGroupAssignmentsErr != nil {
		err := m.fetchConsumerGroupAssignmentsErr
		if m.autoClearError {
			m.fetchConsumerGroupAssignmentsErr = nil
		}
		return nil, err
	}
	resp := m.responses["FetchConsumerGroupAssignments"]
	return resp.(*proto.FetchConsumerGroupAssignmentsResponse), nil
}

func (m *mockAPI) ReportConsumerGroupCoordinator(ctx context.Context,
	in *proto.ReportConsumerGroupCoordinatorRequest) (*proto.ReportConsumerGroupCoordinatorResponse, error) {

	return nil, errors.New("todo")
}
