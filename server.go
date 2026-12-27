package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io/ioutil"
	"os"
	"path"
	"sort"
	"sync"
	"time"
)

//------------------------------------------------------------------------------
//
// Constants
//
//------------------------------------------------------------------------------

const (
	Stopped      = "stopped"
	Initialized  = "initialized"
	Follower     = "follower"
	Candidate    = "candidate"
	Leader       = "leader"
	Snapshotting = "snapshotting"
)

const (
	MaxLogEntriesPerRequest         = 2000
	NumberOfLogEntriesAfterSnapshot = 200
)

const (
	// DefaultHeartbeatInterval is the interval that the leader will send
	// AppendEntriesRequests to followers to maintain leadership.
	DefaultHeartbeatInterval = 50 * time.Millisecond

	DefaultElectionTimeout = 150 * time.Millisecond
)

// ElectionTimeoutThresholdPercent specifies the threshold at which the server
// will dispatch warning events that the heartbeat RTT is too close to the
// election timeout.
const ElectionTimeoutThresholdPercent = 0.8

//------------------------------------------------------------------------------
//
// Errors
//
//------------------------------------------------------------------------------

var NotLeaderError = errors.New("raft.Server: Not current leader")
var DuplicatePeerError = errors.New("raft.Server: Duplicate peer")
var CommandTimeoutError = errors.New("raft: Command timeout")
var StopError = errors.New("raft: Has been stopped")

// ErrSnapshotInProgress is returned when a snapshot is asked for while another
// one is still being written.
var ErrSnapshotInProgress = errors.New("Snapshot: Last snapshot is not finished")

//------------------------------------------------------------------------------
//
// Typedefs
//
//------------------------------------------------------------------------------

// A server is involved in the consensus protocol and can act as a follower,
// candidate or a leader.
type Server interface {
	Name() string
	Context() interface{}
	StateMachine() StateMachine
	Leader() string
	State() string
	Path() string
	LogPath() string
	SnapshotPath(lastIndex uint64, lastTerm uint64) string
	Term() uint64
	CommitIndex() uint64
	VotedFor() string
	MemberCount() int
	QuorumSize() int
	IsLogEmpty() bool
	LogEntries() []*LogEntry
	LastCommandName() string
	GetState() string
	ElectionTimeout() time.Duration
	SetElectionTimeout(duration time.Duration)
	HeartbeatInterval() time.Duration
	SetHeartbeatInterval(duration time.Duration)
	Transporter() Transporter
	SetTransporter(t Transporter)
	AppendEntries(req *AppendEntriesRequest) *AppendEntriesResponse
	RequestVote(req *RequestVoteRequest) *RequestVoteResponse
	RequestSnapshot(req *SnapshotRequest) *SnapshotResponse
	SnapshotRecoveryRequest(req *SnapshotRecoveryRequest) *SnapshotRecoveryResponse
	AddPeer(name string, connectiongString string) error
	RemovePeer(name string) error
	Peers() map[string]*Peer
	Init() error
	Start() error
	Stop()
	Running() bool
	Do(command Command) (interface{}, error)
	TakeSnapshot() error
	LoadSnapshot() error
	AddEventListener(string, EventListener)
	FlushCommitIndex()
}

type server struct {
	*eventDispatcher

	name        string
	path        string
	state       string
	transporter Transporter
	context     interface{}
	currentTerm uint64

	votedFor   string
	log        *Log
	leader     string
	peers      map[string]*Peer
	mutex      sync.RWMutex
	syncedPeer map[string]bool

	// lastLeaderContact is when a valid-term AppendEntries last arrived;
	// within an election timeout of it a pre-vote is denied (leader lease).
	lastLeaderContact time.Time

	// resumed is set when Start finds a saved log and every peer of the last
	// run, for the first follower loop after it.
	resumed           bool
	savedPeers        []string
	missingSavedPeers bool
	peersChangedAt    time.Time
	// Until then, after its leader asked it to take over, this server tries
	// again soon when it is refused a vote.
	hurryUntil time.Time

	stopped           chan bool
	c                 chan *ev
	electionTimeout   time.Duration
	heartbeatInterval time.Duration

	electionTimeoutChanged chan struct{}

	snapshot *Snapshot

	// Held while a snapshot is being written, so only one is ever in flight.
	snapshotMutex sync.Mutex

	stateMachine            StateMachine
	maxLogEntriesPerRequest uint64

	connectionString string

	routineGroup sync.WaitGroup
}

// An internal event to be processed by the server's event loop.
type ev struct {
	target      interface{}
	returnValue interface{}
	c           chan error
}

//------------------------------------------------------------------------------
//
// Constructor
//
//------------------------------------------------------------------------------

// Creates a new server with a log at the given path. transporter must
// not be nil. stateMachine can be nil if snapshotting and log
// compaction is to be disabled. context can be anything (including nil)
// and is not used by the raft package except returned by
// Server.Context(). connectionString can be anything.
func NewServer(name string, path string, transporter Transporter, stateMachine StateMachine, ctx interface{}, connectionString string) (Server, error) {
	if name == "" {
		return nil, errors.New("raft.Server: Name cannot be blank")
	}
	if transporter == nil {
		panic("raft: Transporter required")
	}

	s := &server{
		name:                    name,
		path:                    path,
		transporter:             transporter,
		stateMachine:            stateMachine,
		context:                 ctx,
		state:                   Stopped,
		peers:                   make(map[string]*Peer),
		log:                     newLog(),
		c:                       make(chan *ev, 256),
		electionTimeout:         DefaultElectionTimeout,
		electionTimeoutChanged:  make(chan struct{}, 1),
		heartbeatInterval:       DefaultHeartbeatInterval,
		maxLogEntriesPerRequest: MaxLogEntriesPerRequest,
		connectionString:        connectionString,
	}
	s.eventDispatcher = newEventDispatcher(s)

	// Setup apply function.
	s.log.ApplyFunc = func(e *LogEntry, c Command) (interface{}, error) {
		// Dispatch commit event.
		s.DispatchEvent(newEvent(CommitEventType, e, nil))

		// Apply command to the state machine.
		switch c := c.(type) {
		case CommandApply:
			return c.Apply(&context{
				server:       s,
				currentTerm:  s.currentTerm,
				currentIndex: s.log.internalCurrentIndex(),
				commitIndex:  s.log.commitIndex,
			})
		case deprecatedCommandApply:
			return c.Apply(s)
		default:
			return nil, fmt.Errorf("Command does not implement Apply()")
		}
	}

	return s, nil
}

//------------------------------------------------------------------------------
//
// Accessors
//
//------------------------------------------------------------------------------

//--------------------------------------
// General
//--------------------------------------

// Retrieves the name of the server.
func (s *server) Name() string {
	return s.name
}

// Retrieves the storage path for the server.
func (s *server) Path() string {
	return s.path
}

// The name of the current leader.
func (s *server) Leader() string {
	return s.leader
}

// Retrieves a copy of the peer data.
func (s *server) Peers() map[string]*Peer {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	peers := make(map[string]*Peer)
	for name, peer := range s.peers {
		peers[name] = peer.clone()
	}
	return peers
}

// Retrieves the object that transports requests.
func (s *server) Transporter() Transporter {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.transporter
}

func (s *server) SetTransporter(t Transporter) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.transporter = t
}

// Retrieves the context passed into the constructor.
func (s *server) Context() interface{} {
	return s.context
}

// Retrieves the state machine passed into the constructor.
func (s *server) StateMachine() StateMachine {
	return s.stateMachine
}

// Retrieves the log path for the server.
func (s *server) LogPath() string {
	return path.Join(s.path, "log")
}

// Retrieves the current state of the server.
func (s *server) State() string {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.state
}

// Sets the state of the server.
func (s *server) setState(state string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	// Temporarily store previous values.
	prevState := s.state
	prevLeader := s.leader

	// Update state and leader.
	s.state = state
	if state == Leader {
		s.leader = s.Name()
		s.syncedPeer = make(map[string]bool)
	}

	// Dispatch state and leader change events.
	s.DispatchEvent(newEvent(StateChangeEventType, s.state, prevState))

	if prevLeader != s.leader {
		s.DispatchEvent(newEvent(LeaderChangeEventType, s.leader, prevLeader))
	}
}

// Retrieves the current term of the server.
func (s *server) Term() uint64 {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.currentTerm
}

// Retrieves the current commit index of the server.
func (s *server) CommitIndex() uint64 {
	s.log.mutex.RLock()
	defer s.log.mutex.RUnlock()
	return s.log.commitIndex
}

// Retrieves the name of the candidate this server voted for in this term.
func (s *server) VotedFor() string {
	return s.votedFor
}

// Retrieves whether the server's log has no entries.
func (s *server) IsLogEmpty() bool {
	return s.log.isEmpty()
}

// A list of all the log entries. This should only be used for debugging purposes.
func (s *server) LogEntries() []*LogEntry {
	s.log.mutex.RLock()
	defer s.log.mutex.RUnlock()
	return s.log.entries
}

// A reference to the command name of the last entry.
func (s *server) LastCommandName() string {
	return s.log.lastCommandName()
}

// Get the state of the server for debugging
func (s *server) GetState() string {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return fmt.Sprintf("Name: %s, State: %s, Term: %v, CommitedIndex: %v ", s.name, s.state, s.currentTerm, s.log.commitIndex)
}

// Check if the server is promotable
func (s *server) promotable() bool {
	return s.log.currentIndex() > 0
}

//--------------------------------------
// Membership
//--------------------------------------

// Retrieves the number of member servers in the consensus.
func (s *server) MemberCount() int {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return len(s.peers) + 1
}

// Retrieves the number of servers required to make a quorum.
func (s *server) QuorumSize() int {
	return (s.MemberCount() / 2) + 1
}

func (s *server) hasPeers(names []string) bool {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	for _, name := range names {
		if name != s.name && s.peers[name] == nil {
			return false
		}
	}
	return true
}

// peersUnchangedFor reports whether no peer was added or removed while
// running in the last d.
func (s *server) peersUnchangedFor(d time.Duration) bool {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return time.Since(s.peersChangedAt) >= d
}

// notePeersChanged records a peer change made while running. The caller
// holds s.mutex.
func (s *server) notePeersChanged() {
	if s.state != Stopped && s.state != Initialized {
		s.peersChangedAt = time.Now()
	}
}

//--------------------------------------
// Election timeout
//--------------------------------------

// Retrieves the election timeout.
func (s *server) ElectionTimeout() time.Duration {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.electionTimeout
}

// Sets the election timeout.
func (s *server) SetElectionTimeout(duration time.Duration) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.electionTimeout == duration {
		return
	}
	s.electionTimeout = duration
	select {
	case s.electionTimeoutChanged <- struct{}{}:
	default:
	}
}

//--------------------------------------
// Heartbeat timeout
//--------------------------------------

// Retrieves the heartbeat timeout.
func (s *server) HeartbeatInterval() time.Duration {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.heartbeatInterval
}

// Sets the heartbeat timeout.
func (s *server) SetHeartbeatInterval(duration time.Duration) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.heartbeatInterval = duration
	for _, peer := range s.peers {
		peer.setHeartbeatInterval(duration)
	}
}

//------------------------------------------------------------------------------
//
// Methods
//
//------------------------------------------------------------------------------

//--------------------------------------
// Initialization
//--------------------------------------

// Reg the NOPCommand
func init() {
	RegisterCommand(&NOPCommand{})
	RegisterCommand(&DefaultJoinCommand{})
	RegisterCommand(&DefaultLeaveCommand{})
}

// Start the raft server
// If log entries exist then allow promotion to candidate if no AEs received.
// If no log entries exist then wait for AEs from another node.
// If no log entries exist and a self-join command is issued then
// immediately become leader and commit entry.
func (s *server) Start() error {
	// Exit if the server is already running.
	if s.Running() {
		return fmt.Errorf("raft.Server: Server already running[%v]", s.State())
	}

	if err := s.Init(); err != nil {
		return err
	}

	// stopped needs to be allocated each time server starts
	// because it is closed at `Stop`.
	s.stopped = make(chan bool)
	s.setState(Follower)
	s.missingSavedPeers = !s.hasPeers(s.savedPeers)

	// If no log entries exist then
	// 1. wait for AEs from another node
	// 2. wait for self-join command
	// to set itself promotable
	if !s.promotable() {
		s.debugln("start as a new raft server")

		// If log entries exist then allow promotion to candidate
		// if no AEs received.
	} else {
		s.debugln("start from previous saved state")
		s.resumed = len(s.savedPeers) > 0 && !s.missingSavedPeers
	}

	debugln(s.GetState())

	s.routineGroup.Add(1)
	go func() {
		defer s.routineGroup.Done()
		s.loop()
	}()

	return nil
}

// Init initializes the raft server.
// If there is no previous log file under the given path, Init() will create an empty log file.
// Otherwise, Init() will load in the log entries from the log file.
func (s *server) Init() error {
	if s.Running() {
		return fmt.Errorf("raft.Server: Server already running[%v]", s.State())
	}

	// Server has been initialized or server was stopped after initialized
	// If log has been initialized, we know that the server was stopped after
	// running.
	if s.State() == Initialized || s.log.initialized {
		s.mutex.Lock()
		s.state = Initialized
		s.mutex.Unlock()
		return nil
	}

	// Create snapshot directory if it does not exist
	err := os.Mkdir(path.Join(s.path, "snapshot"), 0700)
	if err != nil && !os.IsExist(err) {
		s.debugln("raft: Snapshot dir error: ", err)
		return fmt.Errorf("raft: Initialization error: %s", err)
	}

	if err := s.readConf(); err != nil {
		s.debugln("raft: Conf file error: ", err)
		return fmt.Errorf("raft: Initialization error: %s", err)
	}

	// Read persisted vote state (currentTerm, votedFor). This overrides
	// any values loaded from the conf file.
	if err := s.readState(); err != nil {
		s.debugln("raft: State file error: ", err)
		return fmt.Errorf("raft: Initialization error: %s", err)
	}

	// Initialize the log and load it up.
	if err := s.log.open(s.LogPath()); err != nil {
		s.debugln("raft: Log error: ", err)
		return fmt.Errorf("raft: Initialization error: %s", err)
	}

	// Update the term to the last term in the log, but keep the
	// persisted currentTerm if it is higher (the term may have been
	// incremented during an election without any log entries written).
	_, logTerm := s.log.lastInfo()
	s.mutex.Lock()
	if logTerm > s.currentTerm {
		s.currentTerm = logTerm
		s.votedFor = ""
	}
	s.state = Initialized
	s.mutex.Unlock()
	return nil
}

// Shuts down the server.
func (s *server) Stop() {
	if s.State() == Stopped {
		return
	}

	close(s.stopped)

	// make sure all goroutines have stopped before we close the log
	s.routineGroup.Wait()

	s.log.close()
	s.setState(Stopped)
}

// Checks if the server is currently running.
func (s *server) Running() bool {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	return s.state != Stopped && s.state != Initialized
}

//--------------------------------------
// Term
//--------------------------------------

// updates the current term for the server. This is only used when a larger
// external term is found.
func (s *server) updateCurrentTerm(term uint64, leaderName string) {
	_assert(term > s.currentTerm,
		"upadteCurrentTerm: update is called when term is not larger than currentTerm")

	// Store previous values temporarily.
	prevTerm := s.currentTerm
	prevLeader := s.leader

	// set currentTerm = T, convert to follower (§5.1)
	// stop heartbeats before step-down
	if s.state == Leader {
		for _, peer := range s.peers {
			peer.stopHeartbeat(false)
		}
	}
	// update the term and clear vote for
	if s.state != Follower {
		s.setState(Follower)
	}

	s.mutex.Lock()
	s.currentTerm = term
	s.leader = leaderName
	s.votedFor = ""
	s.mutex.Unlock()

	s.writeState(term, "")

	// Dispatch change events.
	s.DispatchEvent(newEvent(TermChangeEventType, s.currentTerm, prevTerm))

	if prevLeader != s.leader {
		s.DispatchEvent(newEvent(LeaderChangeEventType, s.leader, prevLeader))
	}
}

//--------------------------------------
// Event Loop
//--------------------------------------

//               ________
//            --|Snapshot|                 timeout
//            |  --------                  ______
// recover    |       ^                   |      |
// snapshot / |       |snapshot           |      |
// higher     |       |                   v      |     recv majority votes
// term       |    --------    timeout    -----------                        -----------
//            |-> |Follower| ----------> | Candidate |--------------------> |  Leader   |
//                 --------               -----------                        -----------
//                    ^          higher term/ |                         higher term |
//                    |            new leader |                                     |
//                    |_______________________|____________________________________ |
// The main event loop for the server
func (s *server) loop() {
	defer s.debugln("server.loop.end")

	state := s.State()

	for state != Stopped {
		s.debugln("server.loop.run ", state)
		switch state {
		case Follower:
			s.followerLoop()
		case Candidate:
			s.candidateLoop()
		case Leader:
			s.leaderLoop()
		case Snapshotting:
			s.snapshotLoop()
		}
		state = s.State()
	}
}

// Sends an event to the event loop to be processed. The function will wait
// until the event is actually processed before returning.
func (s *server) send(value interface{}) (interface{}, error) {
	if !s.Running() {
		return nil, StopError
	}

	event := &ev{target: value, c: make(chan error, 1)}
	select {
	case s.c <- event:
	case <-s.stopped:
		return nil, StopError
	}
	select {
	case <-s.stopped:
		return nil, StopError
	case err := <-event.c:
		return event.returnValue, err
	}
}

func (s *server) sendAsync(value interface{}) {
	if !s.Running() {
		return
	}

	event := &ev{target: value, c: make(chan error, 1)}
	// try a non-blocking send first
	// in most cases, this should not be blocking
	// avoid create unnecessary go routines
	select {
	case s.c <- event:
		return
	default:
	}

	s.routineGroup.Add(1)
	go func() {
		defer s.routineGroup.Done()
		select {
		case s.c <- event:
		case <-s.stopped:
		}
	}()
}

func (s *server) checkQuorumActive(timeout time.Duration) bool {
	s.debugln("check.quorum.active with quorum size: ", s.QuorumSize(), " member count: ", s.MemberCount())
	act := 1
	now := time.Now()
	for _, peer := range s.peers {
		if now.Sub(peer.LastActivity()) < timeout {
			act += 1
		}
	}
	return act >= s.QuorumSize()
}

// The event loop that is run when the server is in a Follower state.
// Responds to RPCs from candidates and leaders.
// Converts to candidate if election timeout elapses without either:
//   1.Receiving valid AppendEntries RPC, or
//   2.Granting vote to candidate
func (s *server) followerLoop() {
	since := time.Now()
	electionTimeout := s.ElectionTimeout()
	timeoutChan := afterBetween(s.ElectionTimeout(), s.ElectionTimeout()*2)

	// A server back from a restart may be the leader the others still wait
	// on, so it campaigns once it misses a few heartbeats; a live leader keeps
	// its place through the pre-vote.
	heartbeat := s.HeartbeatInterval()
	var campaignSoon <-chan time.Time
	if s.resumed && 2*heartbeat < electionTimeout {
		campaignSoon = afterBetween(2*heartbeat, 4*heartbeat)
	}
	s.resumed = false

	for s.State() == Follower {
		s.maybeTakeSnapshot()
		var err error
		update := false
		select {
		case <-s.stopped:
			s.setState(Stopped)
			return

		case e := <-s.c:
			switch req := e.target.(type) {
			case JoinCommand:
				//If no log entries exist and a self-join command is issued
				//then immediately become leader and commit entry.
				if s.log.currentIndex() == 0 && req.NodeName() == s.Name() {
					s.debugln("selfjoin and promote to leader")
					s.setState(Leader)
					s.processCommand(req, e)
				} else {
					err = NotLeaderError
				}
			case *AppendEntriesRequest:
				// If heartbeats get too close to the election timeout then send an event.
				elapsedTime := time.Now().Sub(since)
				if elapsedTime > time.Duration(float64(electionTimeout)*ElectionTimeoutThresholdPercent) {
					s.DispatchEvent(newEvent(ElectionTimeoutThresholdEventType, elapsedTime, nil))
				}
				e.returnValue, update = s.processAppendEntriesRequest(req)
			case *RequestVoteRequest:
				e.returnValue, update = s.processRequestVoteRequest(req)
				// Our leader asking for a vote past its term no longer leads,
				// most likely after a restart. One of us who kept running
				// takes over soon instead of waiting out its lease.
				if req.Prevote && s.leader != "" && req.CandidateName == s.leader && req.Term > s.currentTerm {
					s.leader = ""
					s.DispatchEvent(newEvent(LeaderChangeEventType, s.leader, req.CandidateName))
					heartbeat = s.HeartbeatInterval()
					campaignSoon = afterBetween(2*heartbeat, 4*heartbeat)
					s.hurryUntil = time.Now().Add(s.ElectionTimeout())
				}
			case *SnapshotRequest:
				e.returnValue = s.processSnapshotRequest(req)
			default:
				err = NotLeaderError
			}
			// Callback to event.
			e.c <- err

		case <-timeoutChan:
			// only allow synced follower to promote to candidate
			if s.promotable() {
				s.setState(Candidate)
			} else {
				update = true
			}

		case <-campaignSoon:
			campaignSoon = nil
			if s.promotable() && s.MemberCount() > 1 && !s.missingSavedPeers && s.peersUnchangedFor(s.ElectionTimeout()) {
				s.setState(Candidate)
			}
		}

		// Converts to candidate if election timeout elapses without either:
		//   1.Receiving valid AppendEntries RPC, or
		//   2.Granting vote to candidate
		if update {
			since = time.Now()
			timeoutChan = afterBetween(s.ElectionTimeout(), s.ElectionTimeout()*2)
			campaignSoon = nil
		}
	}
}

// The event loop that is run when the server is in a Candidate state.
func (s *server) candidateLoop() {
	// Clear leader value.
	prevLeader := s.leader
	s.leader = ""
	if prevLeader != s.leader {
		s.DispatchEvent(newEvent(LeaderChangeEventType, s.leader, prevLeader))
	}

	lastLogIndex, lastLogTerm := s.log.lastInfo()
	doVote := true
	prevote := true
	votesGranted := 0
	votesFrom := map[*Peer]bool{}
	var timeoutChan <-chan time.Time
	var respChan chan *RequestVoteResponse

	for s.State() == Candidate {
		if doVote {
			var voteTerm uint64
			if prevote {
				// PreVote (Raft thesis §9.6): ask for votes under the term
				// the election would use, without raising it. A server cut
				// off from a quorum loops here instead of inflating its
				// term and deposing the healthy leader on rejoin.
				voteTerm = s.currentTerm + 1
			} else {
				// Increment current term, vote for self.
				s.mutex.Lock()
				s.currentTerm++
				s.votedFor = s.name
				voteTerm = s.currentTerm
				s.mutex.Unlock()
				s.writeState(voteTerm, s.name)
			}

			// Send RequestVote RPCs to all other servers. Each round's
			// workers get their own request and channel so a delayed
			// worker cannot vote under the wrong flag or answer into a
			// later round.
			respChan = make(chan *RequestVoteResponse, len(s.peers))
			candidate := s.name
			for _, peer := range s.peers {
				req := newRequestVoteRequest(voteTerm, candidate, lastLogIndex, lastLogTerm, prevote)
				s.routineGroup.Add(1)
				go func(peer *Peer, c chan *RequestVoteResponse) {
					defer s.routineGroup.Done()
					peer.sendVoteRequest(req, c)
				}(peer, respChan)
			}

			// Wait for either:
			//   * Votes received from majority of servers: become leader
			//   * AppendEntries RPC received from new leader: step down.
			//   * Election timeout elapses without election resolution: increment term, start new election
			//   * Discover higher term: step down (§5.1)
			votesGranted = 1
			votesFrom = map[*Peer]bool{}
			timeoutChan = afterBetween(s.ElectionTimeout(), s.ElectionTimeout()*2)
			doVote = false
		}

		// If we received enough votes then stop waiting for more votes.
		// A won pre-vote starts the real election; a won election leads.
		if votesGranted == s.QuorumSize() {
			if prevote {
				prevote = false
				doVote = true
				continue
			}
			s.debugln("server.candidate.recv.enough.votes")
			s.setState(Leader)
			return
		}

		// Collect votes from peers.
		select {
		case <-s.stopped:
			s.setState(Stopped)
			return

		case resp := <-respChan:
			if votesFrom[resp.peer] {
				continue
			}
			if success := s.processVoteResponse(resp, prevote); success {
				s.debugln("server.candidate.vote.granted: ", votesGranted)
				votesFrom[resp.peer] = true
				votesGranted++
			} else if time.Now().Before(s.hurryUntil) {
				heartbeat := s.HeartbeatInterval()
				timeoutChan = afterBetween(2*heartbeat, 4*heartbeat)
			}

		case e := <-s.c:
			var err error
			switch req := e.target.(type) {
			case Command:
				err = NotLeaderError
			case *AppendEntriesRequest:
				e.returnValue, _ = s.processAppendEntriesRequest(req)
			case *RequestVoteRequest:
				e.returnValue, _ = s.processRequestVoteRequest(req)
			}

			// Callback to event.
			e.c <- err

		case <-timeoutChan:
			// A new candidacy always probes with a pre-vote first.
			prevote = true
			doVote = true
		}
	}
}

// The event loop that is run when the server is in a Leader state.
func (s *server) leaderLoop() {
	logIndex, _ := s.log.lastInfo()

	// Update the peers prevLogIndex to leader's lastLogIndex and start heartbeat.
	s.debugln("leaderLoop.set.PrevIndex to ", logIndex)
	for _, peer := range s.peers {
		peer.setPrevLogIndex(logIndex)
		peer.startHeartbeat()
	}

	// Commit a NOP after the server becomes leader. From the Raft paper:
	// "Upon election: send initial empty AppendEntries RPCs (heartbeat) to
	// each server; repeat during idle periods to prevent election timeouts
	// (§5.2)". The heartbeats started above do the "idle" period work.
	s.routineGroup.Add(1)
	go func() {
		defer s.routineGroup.Done()
		s.Do(NOPCommand{})
	}()

	quorumCheck := afterIfPositive(s.ElectionTimeout())
	// Begin to collect response from followers
	for s.State() == Leader {
		s.maybeTakeSnapshot()
		var err error
		select {
		case <-s.stopped:
			// Stop all peers before stop
			for _, peer := range s.peers {
				peer.stopHeartbeat(false)
			}
			s.setState(Stopped)
			s.askPeersToTakeOver()
			return

		case <-s.electionTimeoutChanged:
			quorumCheck = afterIfPositive(s.ElectionTimeout())

		case <-quorumCheck:
			timeout := s.ElectionTimeout()
			quorumCheck = afterIfPositive(timeout)
			// Split-brain
			if timeout > 0 && s.checkQuorumActive(timeout) == false {
				s.debugln("step.down.to.follower")
				var wg sync.WaitGroup
				for _, peer := range s.peers {
					wg.Add(1)
					go func(peer *Peer) {
						defer wg.Done()
						peer.stopHeartbeat(false)
					}(peer)
				}
				wg.Wait()

				s.leader = ""
				s.setState(Follower)
			}
		case e := <-s.c:
			switch req := e.target.(type) {
			case Command:
				s.processCommand(req, e)
				for _, peer := range s.peers {
					peer.AppendEntryRequestChan <- true
				}
				continue
			case *AppendEntriesRequest:
				e.returnValue, _ = s.processAppendEntriesRequest(req)
			case *AppendEntriesResponse:
				s.processAppendEntriesResponse(req)
			case *RequestVoteRequest:
				e.returnValue, _ = s.processRequestVoteRequest(req)
			}

			// Callback to event.
			e.c <- err
		}
	}

	s.syncedPeer = nil
}

// askPeersToTakeOver sends the peers the pre-vote of a leader that no longer
// leads, on which they campaign soon. It comes after the last heartbeat,
// which would have them follow this server again.
func (s *server) askPeersToTakeOver() {
	lastLogIndex, lastLogTerm := s.log.lastInfo()
	var wg sync.WaitGroup
	for _, peer := range s.peers {
		req := newRequestVoteRequest(s.currentTerm+1, s.name, lastLogIndex, lastLogTerm, true)
		wg.Add(1)
		go func(peer *Peer) {
			defer wg.Done()
			peer.sendVoteRequest(req, make(chan *RequestVoteResponse, 1))
		}(peer)
	}
	wg.Wait()
}

func (s *server) snapshotLoop() {
	for s.State() == Snapshotting {
		var err error
		select {
		case <-s.stopped:
			s.setState(Stopped)
			return

		case e := <-s.c:
			switch req := e.target.(type) {
			case Command:
				err = NotLeaderError
			case *AppendEntriesRequest:
				e.returnValue, _ = s.processAppendEntriesRequest(req)
			case *RequestVoteRequest:
				e.returnValue, _ = s.processRequestVoteRequest(req)
			case *SnapshotRecoveryRequest:
				e.returnValue = s.processSnapshotRecoveryRequest(req)
			}
			// Callback to event.
			e.c <- err
		}
	}
}

//--------------------------------------
// Commands
//--------------------------------------

// Attempts to execute a command and replicate it. The function will return
// when the command has been successfully committed or an error has occurred.

func (s *server) Do(command Command) (interface{}, error) {
	return s.send(command)
}

// Processes a command.
func (s *server) processCommand(command Command, e *ev) {
	s.debugln("server.command.process")

	// Create an entry for the command in the log.
	entry, err := s.log.createEntry(s.currentTerm, command, e)

	if err != nil {
		s.debugln("server.command.log.entry.error:", err)
		e.c <- err
		return
	}

	if err := s.log.appendEntry(entry); err != nil {
		s.debugln("server.command.log.error:", err)
		e.c <- err
		return
	}

	s.syncedPeer[s.Name()] = true
	if len(s.peers) == 0 {
		commitIndex := s.log.currentIndex()
		s.log.setCommitIndex(commitIndex)
		s.debugln("commit index ", commitIndex)
	}
}

//--------------------------------------
// Append Entries
//--------------------------------------

// Appends zero or more log entry from the leader to this server.
func (s *server) AppendEntries(req *AppendEntriesRequest) *AppendEntriesResponse {
	ret, _ := s.send(req)
	resp, _ := ret.(*AppendEntriesResponse)
	return resp
}

// Processes the "append entries" request.
func (s *server) processAppendEntriesRequest(req *AppendEntriesRequest) (*AppendEntriesResponse, bool) {
	s.traceln("server.ae.process")

	if req.Term < s.currentTerm {
		s.debugln("server.ae.error: stale term")
		return newAppendEntriesResponse(s.currentTerm, false, s.log.currentIndex(), s.log.CommitIndex()), false
	}

	s.mutex.Lock()
	s.lastLeaderContact = time.Now()
	s.mutex.Unlock()

	if req.Term == s.currentTerm {
		// Two leaders in the same term violates Raft's safety guarantee
		// (§5.1). The previous code panicked here via _assert, which is
		// too aggressive for production: a stale AppendEntries from a
		// previous incarnation (e.g. a single-node server that self-joined
		// at term 0) can trigger it under hard-to-reproduce timing. Step
		// down to Follower instead so the other leader prevails.
		if s.State() == Leader {
			s.debugln("server.ae.leader.step.down.same.term: ", s.currentTerm)
			var wg sync.WaitGroup
			for _, peer := range s.peers {
				wg.Add(1)
				go func(peer *Peer) {
					defer wg.Done()
					peer.stopHeartbeat(false)
				}(peer)
			}
			wg.Wait()
			s.leader = ""
			s.setState(Follower)
		}

		// step-down to follower when it is a candidate
		if s.state == Candidate {
			// change state to follower
			s.setState(Follower)
		}

		// discover new leader when candidate
		// save leader name when follower
		prevLeader := s.leader
		s.leader = req.LeaderName
		if prevLeader != s.leader {
			s.DispatchEvent(newEvent(LeaderChangeEventType, s.leader, prevLeader))
		}

	} else {
		// Update term and leader.
		s.updateCurrentTerm(req.Term, req.LeaderName)
	}

	// Reject if log doesn't contain a matching previous entry.
	if err := s.log.truncate(req.PrevLogIndex, req.PrevLogTerm); err != nil {
		s.debugln("server.ae.truncate.error: ", err)
		return newAppendEntriesResponse(s.currentTerm, false, s.log.currentIndex(), s.log.CommitIndex()), true
	}

	// Append entries to the log.
	if err := s.log.appendEntries(req.Entries); err != nil {
		s.debugln("server.ae.append.error: ", err)
		return newAppendEntriesResponse(s.currentTerm, false, s.log.currentIndex(), s.log.CommitIndex()), true
	}

	// Commit up to the commit index.
	if err := s.log.setCommitIndex(req.CommitIndex); err != nil {
		s.debugln("server.ae.commit.error: ", err)
		return newAppendEntriesResponse(s.currentTerm, false, s.log.currentIndex(), s.log.CommitIndex()), true
	}

	// once the server appended and committed all the log entries from the leader

	return newAppendEntriesResponse(s.currentTerm, true, s.log.currentIndex(), s.log.CommitIndex()), true
}

// Processes the "append entries" response from the peer. This is only
// processed when the server is a leader. Responses received during other
// states are dropped.
func (s *server) processAppendEntriesResponse(resp *AppendEntriesResponse) {
	// If we find a higher term then change to a follower and exit.
	if resp.Term() > s.Term() {
		s.updateCurrentTerm(resp.Term(), "")
		return
	}

	// panic response if it's not successful.
	if !resp.Success() {
		return
	}

	// if one peer successfully append a log from the leader term,
	// we add it to the synced list
	if resp.append == true {
		s.syncedPeer[resp.peer] = true
	}

	// Increment the commit count to make sure we have a quorum before committing.
	if len(s.syncedPeer) < s.QuorumSize() {
		return
	}

	// Determine the committed index that a majority has.
	var indices []uint64
	indices = append(indices, s.log.currentIndex())
	for _, peer := range s.peers {
		indices = append(indices, peer.getPrevLogIndex())
	}
	sort.Sort(sort.Reverse(uint64Slice(indices)))

	// We can commit up to the index which the majority of the members have appended.
	commitIndex := indices[s.QuorumSize()-1]
	committedIndex := s.log.commitIndex

	if commitIndex > committedIndex {
		// leader needs to do a fsync before committing log entries
		s.log.sync()
		s.log.setCommitIndex(commitIndex)
		s.debugln("commit index ", commitIndex)
	}
}

// processVoteReponse processes a vote request:
// 1. if the vote is granted for the current term of the candidate, return true;
//    a pre-vote grant counts at any term — a voter without PreVote support
//    records a real vote at the campaign term, which the election re-claims,
//    while stepping down on its answer would deadlock a mixed-version cluster
// 2. if the vote is denied due to smaller term, update the term of this server
//    which will also cause the candidate to step-down, and return false.
// 3. if the vote is for a smaller term, ignore it and return false.
func (s *server) processVoteResponse(resp *RequestVoteResponse, prevote bool) bool {
	if resp.VoteGranted && (prevote || resp.Term == s.currentTerm) {
		return true
	}
	if resp.Term > s.currentTerm {
		s.debugln("server.candidate.vote.failed")
		s.updateCurrentTerm(resp.Term, "")
		return false
	}
	s.debugln("server.candidate.vote: denied")
	return false
}

//--------------------------------------
// Request Vote
//--------------------------------------

// Requests a vote from a server. A vote can be obtained if the vote's term is
// at the server's current term and the server has not made a vote yet. A vote
// can also be obtained if the term is greater than the server's current term.
func (s *server) RequestVote(req *RequestVoteRequest) *RequestVoteResponse {
	ret, _ := s.send(req)
	resp, _ := ret.(*RequestVoteResponse)
	return resp
}

// Processes a "request vote" request.
func (s *server) processRequestVoteRequest(req *RequestVoteRequest) (*RequestVoteResponse, bool) {

	if req.Prevote {
		return s.processPrevoteRequest(req), false
	}

	// If the request is coming from an old term then reject it.
	if req.Term < s.Term() {
		s.debugln("server.rv.deny.vote: cause stale term")
		return newRequestVoteResponse(s.currentTerm, false), false
	}

	// If the term of the request peer is larger than this node, update the term
	// If the term is equal and we've already voted for a different candidate then
	// don't vote for this candidate.
	if req.Term > s.Term() {
		s.updateCurrentTerm(req.Term, "")
	} else if s.votedFor != "" && s.votedFor != req.CandidateName {
		s.debugln("server.deny.vote: cause duplicate vote: ", req.CandidateName,
			" already vote for ", s.votedFor)
		return newRequestVoteResponse(s.currentTerm, false), false
	}

	// If the candidate's log is not at least as up-to-date as our last log then don't vote.
	lastIndex, lastTerm := s.log.lastInfo()
	if lastIndex > req.LastLogIndex || lastTerm > req.LastLogTerm {
		s.debugln("server.deny.vote: cause out of date log: ", req.CandidateName,
			"Index :[", lastIndex, "]", " [", req.LastLogIndex, "]",
			"Term :[", lastTerm, "]", " [", req.LastLogTerm, "]")
		return newRequestVoteResponse(s.currentTerm, false), false
	}

	// If we made it this far then cast a vote and reset our election time out.
	s.debugln("server.rv.vote: ", s.name, " votes for", req.CandidateName, "at term", req.Term)
	s.mutex.Lock()
	s.votedFor = req.CandidateName
	currentTerm := s.currentTerm
	s.mutex.Unlock()
	s.writeState(currentTerm, req.CandidateName)

	return newRequestVoteResponse(currentTerm, true), true
}

// Answers a pre-vote probe (Raft thesis §9.6). The request's Term is the one
// the candidate would campaign under; granting never changes our term,
// recorded vote, or election timer.
func (s *server) processPrevoteRequest(req *RequestVoteRequest) *RequestVoteResponse {

	// Deny a would-be term that is not newer than ours.
	if req.Term <= s.currentTerm {
		s.debugln("server.rv.deny.prevote: cause stale term")
		return newRequestVoteResponse(s.currentTerm, false)
	}

	// Deny while a live leader was heard from within the election timeout;
	// the candidate would only interrupt a healthy leader.
	if s.State() == Leader || (s.leader != "" && time.Since(s.lastLeaderContact) < s.ElectionTimeout()) {
		s.debugln("server.rv.deny.prevote: cause live leader ", s.leader)
		return newRequestVoteResponse(s.currentTerm, false)
	}

	// If the candidate's log is not at least as up-to-date as our last log then don't vote.
	lastIndex, lastTerm := s.log.lastInfo()
	if lastIndex > req.LastLogIndex || lastTerm > req.LastLogTerm {
		s.debugln("server.deny.prevote: cause out of date log: ", req.CandidateName)
		return newRequestVoteResponse(s.currentTerm, false)
	}

	s.debugln("server.rv.prevote: ", s.name, " pre-votes for", req.CandidateName, "at term", req.Term)
	return newRequestVoteResponse(s.currentTerm, true)
}

//--------------------------------------
// Membership
//--------------------------------------

// Adds a peer to the server.
func (s *server) AddPeer(name string, connectiongString string) error {
	s.mutex.RLock()
	existing, peerCount := s.peers[name], len(s.peers)
	s.mutex.RUnlock()

	s.debugln("server.peer.add: ", name, peerCount)

	// Do not allow peers to be added twice.
	if existing != nil {
		return nil
	}

	// Skip the Peer if it has the same name as the Server
	if s.name != name {
		peer := newPeer(s, name, connectiongString, s.heartbeatInterval)

		if s.State() == Leader {
			peer.startHeartbeat()
		}

		s.mutex.Lock()
		s.peers[peer.Name] = peer
		s.notePeersChanged()
		s.mutex.Unlock()

		s.DispatchEvent(newEvent(AddPeerEventType, name, nil))
	}

	// Write the configuration to file.
	s.writeConf()

	return nil
}

// Removes a peer from the server.
func (s *server) RemovePeer(name string) error {
	s.mutex.RLock()
	peer, peerCount := s.peers[name], len(s.peers)
	s.mutex.RUnlock()

	s.debugln("server.peer.remove: ", name, peerCount)

	// Skip the Peer if it has the same name as the Server
	if name != s.Name() {
		// Return error if peer doesn't exist.
		if peer == nil {
			return fmt.Errorf("raft: Peer not found: %s", name)
		}

		// Stop peer and remove it.
		if s.State() == Leader {
			// We create a go routine here to avoid potential deadlock.
			// We are holding log write lock when reach this line of code.
			// Peer.stopHeartbeat can be blocked without go routine, if the
			// target go routine (which we want to stop) is calling
			// log.getEntriesAfter and waiting for log read lock.
			// So we might be holding log lock and waiting for log lock,
			// which lead to a deadlock.
			// TODO(xiangli) refactor log lock
			s.routineGroup.Add(1)
			go func() {
				defer s.routineGroup.Done()
				peer.stopHeartbeat(true)
			}()
		}

		s.mutex.Lock()
		delete(s.peers, name)
		s.notePeersChanged()
		s.mutex.Unlock()

		s.DispatchEvent(newEvent(RemovePeerEventType, name, nil))
	}

	// Write the configuration to file.
	s.writeConf()

	return nil
}

//--------------------------------------
// Log compaction
//--------------------------------------
func (s *server) maybeTakeSnapshot() {
	if s.stateMachine != nil && len(s.LogEntries()) > NumberOfLogEntriesAfterSnapshot*2 {
		s.routineGroup.Add(1)
		go func() {
			defer s.routineGroup.Done()
			if err := s.TakeSnapshot(); err != nil {
				s.debugln("error create snapshot ", err)
			}
		}()
	}
}

func (s *server) TakeSnapshot() error {
	if s.stateMachine == nil {
		return errors.New("Snapshot: Cannot create snapshot. Missing state machine.")
	}

	// Exit if the server is currently creating a snapshot. The event loops ask
	// for a snapshot on every iteration and callers may ask at any time, so
	// without this gate several goroutines build one at once and whichever
	// finishes first clears the shared state the others are still writing to.
	if !s.snapshotMutex.TryLock() {
		return ErrSnapshotInProgress
	}
	defer s.snapshotMutex.Unlock()

	// TODO: acquire the lock and no more committed is allowed
	// This will be done after finishing refactoring heartbeat
	s.debugln("take.snapshot")

	lastIndex, lastTerm := s.log.commitInfo()

	// check if there is log has been committed since the
	// last snapshot.
	if lastIndex == s.log.startIndex {
		return nil
	}

	state, err := s.stateMachine.Save()
	if err != nil {
		return err
	}

	// Clone the list of peers. This runs off the event loop, so it needs the lock
	// that guards the map against AddPeer and RemovePeer.
	s.mutex.RLock()
	peers := make([]*Peer, 0, len(s.peers)+1)
	for _, peer := range s.peers {
		peers = append(peers, peer.clone())
	}
	s.mutex.RUnlock()
	peers = append(peers, &Peer{Name: s.Name(), ConnectionString: s.connectionString})

	snapshot := &Snapshot{lastIndex, lastTerm, peers, state, s.SnapshotPath(lastIndex, lastTerm)}
	if err := s.saveSnapshot(snapshot); err != nil {
		return err
	}

	// We keep some log entries after the snapshot.
	// We do not want to send the whole snapshot to the slightly slow machines
	if lastIndex > NumberOfLogEntriesAfterSnapshot && lastIndex-s.log.startIndex > NumberOfLogEntriesAfterSnapshot {
		compactIndex := lastIndex - NumberOfLogEntriesAfterSnapshot
		entry := s.log.getEntry(compactIndex)
		if entry != nil && entry.pb != nil {
			compactTerm := entry.Term()
			s.log.compact(compactIndex, compactTerm)
		}
	}

	return nil
}

// Writes the snapshot to disk and makes it the current one.
func (s *server) saveSnapshot(snapshot *Snapshot) error {
	if snapshot == nil {
		return errors.New("snapshot.is.nil")
	}

	// Write snapshot to disk.
	if err := snapshot.save(); err != nil {
		return err
	}

	s.installSnapshot(snapshot)

	return nil
}

// Makes a snapshot already written to disk the current one, and deletes the file
// of the snapshot it replaces. Callers with a fallible step between writing and
// installing use this directly, so a snapshot they abandon stays uninstalled.
func (s *server) installSnapshot(snapshot *Snapshot) {
	previous := s.snapshot
	s.snapshot = snapshot

	// Delete the previous snapshot if there is any change
	if previous != nil && !previous.sameAs(snapshot) {
		previous.remove()
	}
}

// Retrieves the log path for the server.
func (s *server) SnapshotPath(lastIndex uint64, lastTerm uint64) string {
	return path.Join(s.path, "snapshot", fmt.Sprintf("%v_%v.ss", lastTerm, lastIndex))
}

// Picks the snapshot covering the most of the log out of the names of a snapshot
// directory, ignoring names that are not snapshots. Returns "" if none are.
func latestSnapshotName(filenames []string) string {
	var latest string
	var latestTerm, latestIndex uint64

	for _, filename := range filenames {
		var term, index uint64
		if n, err := fmt.Sscanf(filename, "%d_%d.ss", &term, &index); n != 2 || err != nil {
			continue
		}
		// Sscanf stops at the end of the format and ignores whatever follows, so
		// check the name is one we would have written and nothing more.
		if fmt.Sprintf("%v_%v.ss", term, index) != filename {
			continue
		}
		if latest == "" || index > latestIndex || (index == latestIndex && term > latestTerm) {
			latest, latestTerm, latestIndex = filename, term, index
		}
	}

	return latest
}

func (s *server) RequestSnapshot(req *SnapshotRequest) *SnapshotResponse {
	ret, _ := s.send(req)
	resp, _ := ret.(*SnapshotResponse)
	return resp
}

func (s *server) processSnapshotRequest(req *SnapshotRequest) *SnapshotResponse {
	// If the follower’s log contains an entry at the snapshot’s last index with a term
	// that matches the snapshot’s last term, then the follower already has all the
	// information found in the snapshot and can reply false.
	entry := s.log.getEntry(req.LastIndex)

	if entry != nil && entry.Term() == req.LastTerm {
		return newSnapshotResponse(false)
	}

	// Update state.
	s.setState(Snapshotting)

	return newSnapshotResponse(true)
}

func (s *server) SnapshotRecoveryRequest(req *SnapshotRecoveryRequest) *SnapshotRecoveryResponse {
	ret, _ := s.send(req)
	resp, _ := ret.(*SnapshotRecoveryResponse)
	return resp
}

func (s *server) processSnapshotRecoveryRequest(req *SnapshotRecoveryRequest) *SnapshotRecoveryResponse {
	// Recovery replaces the state machine, peers and log that a snapshot is built
	// from, so wait for any snapshot this server is writing on its own.
	s.snapshotMutex.Lock()
	defer s.snapshotMutex.Unlock()

	// A recovery that does not run to the end has to leave this server able to
	// come back from what is on disk, and must not be reported as done. Going
	// back to follower lets the leader start the handshake again, which it cannot
	// do while we sit in snapshotLoop: that loop has no case for a
	// SnapshotRequest.
	abort := func(step string, err error) *SnapshotRecoveryResponse {
		s.debugln("snapshot.recovery.failed: ", step, err)
		s.setState(Follower)
		return newSnapshotRecoveryResponse(req.LastTerm, false, s.log.CommitIndex())
	}

	// Write the snapshot to one side, then put it in place, and only then drop the
	// log it stands in for. Compacting first would leave a window where the
	// entries are gone and the snapshot that replaces them is still off to the
	// side, where a restart does not look for it. Staging keeps the snapshot
	// already at this path whole until this one is complete, since a recovery
	// covering the same point writes to that same path.
	snapshot := &Snapshot{req.LastIndex, req.LastTerm, req.Peers, req.State, s.SnapshotPath(req.LastIndex, req.LastTerm)}
	if err := snapshot.stage(); err != nil {
		return abort("save", err)
	}
	if err := snapshot.commit(); err != nil {
		snapshot.discard()
		return abort("save", err)
	}
	s.installSnapshot(snapshot)

	// Recover state sent from request. A state machine that will not take the
	// snapshot leaves the entries it stands in for as the only thing this server
	// can still serve from, so this has to answer for itself before the log goes,
	// rather than bring the process down on top of a log that is already gone.
	if err := s.stateMachine.Recovery(req.State); err != nil {
		return abort("recovery", err)
	}

	// Recover the cluster configuration.
	s.mutex.Lock()
	s.peers = make(map[string]*Peer)
	s.mutex.Unlock()
	for _, peer := range req.Peers {
		s.AddPeer(peer.Name, peer.ConnectionString)
	}

	// Update log state. req.LastTerm is the snapshot's last log term, which can
	// lag the current election term; adopt it only when it advances currentTerm
	// (§5.1) so a recovered server never campaigns below a term it already saw.
	s.mutex.Lock()
	if req.LastTerm > s.currentTerm {
		s.currentTerm = req.LastTerm
		s.votedFor = ""
	}
	currentTerm, votedFor := s.currentTerm, s.votedFor
	s.mutex.Unlock()

	// Persist the retained term before compacting: the entries that raised it
	// can be among the ones this recovery drops.
	s.writeState(currentTerm, votedFor)

	// Clear the previous log entries. On failure they stay, which costs nothing:
	// log.open skips whatever the snapshot already covers. The commit index has
	// to wait for this, though, since one that reaches past the entries we still
	// have makes commitInfo read off the end.
	if err := s.log.compact(req.LastIndex, req.LastTerm); err != nil {
		return abort("compact", err)
	}
	s.log.updateCommitIndex(req.LastIndex)

	// snapshotLoop has no election timer, so staying in it would stop this server from campaigning.
	s.setState(Follower)

	return newSnapshotRecoveryResponse(req.LastTerm, true, req.LastIndex)
}

// Load a snapshot at restart
func (s *server) LoadSnapshot() error {
	// Open snapshot/ directory.
	dir, err := os.OpenFile(path.Join(s.path, "snapshot"), os.O_RDONLY, 0)
	if err != nil {
		s.debugln("cannot.open.snapshot: ", err)
		return err
	}

	// Retrieve a list of all snapshots.
	filenames, err := dir.Readdirnames(-1)
	if err != nil {
		dir.Close()
		panic(err)
	}
	dir.Close()

	// Grab the latest snapshot. The names carry the term and index they cover, so
	// read those rather than comparing the names as text, under which "1_10.ss"
	// comes before "1_9.ss". Names we would not have written are skipped, so a
	// snapshot staged but never put in place is never loaded as the newest one.
	latest := latestSnapshotName(filenames)
	if latest == "" {
		s.debugln("no.snapshot.to.load")
		return nil
	}
	snapshotPath := path.Join(s.path, "snapshot", latest)

	// Read snapshot data.
	file, err := os.OpenFile(snapshotPath, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer file.Close()

	// Check checksum.
	var checksum uint32
	n, err := fmt.Fscanf(file, "%08x\n", &checksum)
	if err != nil {
		return err
	} else if n != 1 {
		return errors.New("checksum.err: bad.snapshot.file")
	}

	// Load remaining snapshot contents.
	b, err := ioutil.ReadAll(file)
	if err != nil {
		return err
	}

	// Generate checksum.
	byteChecksum := crc32.ChecksumIEEE(b)
	if uint32(checksum) != byteChecksum {
		s.debugln(checksum, " ", byteChecksum)
		return errors.New("bad snapshot file")
	}

	// Decode snapshot.
	if err = json.Unmarshal(b, &s.snapshot); err != nil {
		s.debugln("unmarshal.snapshot.error: ", err)
		return err
	}

	// Recover snapshot into state machine.
	if err = s.stateMachine.Recovery(s.snapshot.State); err != nil {
		s.debugln("recovery.snapshot.error: ", err)
		return err
	}

	// Recover cluster configuration.
	for _, peer := range s.snapshot.Peers {
		s.AddPeer(peer.Name, peer.ConnectionString)
	}

	// Update log state.
	s.log.startTerm = s.snapshot.LastTerm
	s.log.startIndex = s.snapshot.LastIndex
	s.log.updateCommitIndex(s.snapshot.LastIndex)

	return err
}

//--------------------------------------
// Config File
//--------------------------------------

// Flushes commit index to the disk.
// So when the raft server restarts, it will commit upto the flushed commitIndex.
func (s *server) FlushCommitIndex() {
	s.debugln("server.conf.update")
	// Write the configuration to file.
	s.writeConf()
}

func (s *server) writeConf() {

	s.mutex.RLock()
	peers := make([]*Peer, len(s.peers))

	i := 0
	for _, peer := range s.peers {
		peers[i] = peer.clone()
		i++
	}
	currentTerm := s.currentTerm
	votedFor := s.votedFor
	s.mutex.RUnlock()

	r := &Config{
		CommitIndex: s.log.commitIndex,
		Peers:       peers,
		CurrentTerm: currentTerm,
		VotedFor:    votedFor,
	}

	b, err := json.Marshal(r)
	if err != nil {
		panic(err)
	}

	confPath := path.Join(s.path, "conf")
	tmpConfPath := path.Join(s.path, "conf.tmp")

	err = writeFileSynced(tmpConfPath, b, 0600)

	if err != nil {
		panic(err)
	}

	if err := os.Rename(tmpConfPath, confPath); err != nil {
		panic(err)
	}
}

// Read the configuration for the server.
func (s *server) readConf() error {
	confPath := path.Join(s.path, "conf")
	s.debugln("readConf.open ", confPath)

	// open conf file
	b, err := ioutil.ReadFile(confPath)

	if err != nil {
		return nil
	}

	conf := &Config{}

	if err = json.Unmarshal(b, conf); err != nil {
		return err
	}

	s.log.updateCommitIndex(conf.CommitIndex)

	s.savedPeers = nil
	for _, peer := range conf.Peers {
		s.savedPeers = append(s.savedPeers, peer.Name)
	}

	// Load persisted currentTerm and votedFor from conf for backwards
	// compatibility. These will be overridden by the state file if present.
	s.currentTerm = conf.CurrentTerm
	s.votedFor = conf.VotedFor

	return nil
}

// readState loads persisted currentTerm and votedFor from the state file.
func (s *server) readState() error {
	statePath := path.Join(s.path, "state")

	b, err := ioutil.ReadFile(statePath)
	if err != nil {
		if os.IsNotExist(err) {
			// State file may not exist on first run or on upgrade from
			// a version that did not persist state. This is not an error.
			return nil
		}
		return err
	}

	state := &struct {
		CurrentTerm uint64 `json:"currentTerm"`
		VotedFor    string `json:"votedFor"`
	}{}

	if err = json.Unmarshal(b, state); err != nil {
		return err
	}

	s.currentTerm = state.CurrentTerm
	s.votedFor = state.VotedFor

	return nil
}

// writeState persists currentTerm and votedFor to stable storage.
// This must be called before responding to RequestVote RPCs and
// before sending RequestVote RPCs (i.e., before starting an election).
// Per the Raft paper §5.2, currentTerm and votedFor must be persisted
// to prevent a node from voting twice in the same term after a restart.
func (s *server) writeState(currentTerm uint64, votedFor string) {
	if s.path == "" {
		return
	}

	b, err := json.Marshal(&struct {
		CurrentTerm uint64 `json:"currentTerm"`
		VotedFor    string `json:"votedFor"`
	}{
		CurrentTerm: currentTerm,
		VotedFor:    votedFor,
	})
	if err != nil {
		panic(fmt.Sprintf("raft: failed to marshal state: %v", err))
	}

	statePath := path.Join(s.path, "state")
	tmpStatePath := path.Join(s.path, "state.tmp")

	if err := writeFileSynced(tmpStatePath, b, 0600); err != nil {
		panic(fmt.Sprintf("raft: failed to write state: %v", err))
	}
	if err := os.Rename(tmpStatePath, statePath); err != nil {
		panic(fmt.Sprintf("raft: failed to rename state: %v", err))
	}
	if err := syncDir(s.path); err != nil {
		panic(fmt.Sprintf("raft: failed to sync state dir: %v", err))
	}
}

//--------------------------------------
// Debugging
//--------------------------------------

func (s *server) debugln(v ...interface{}) {
	if logLevel > Debug {
		debugf("[%s Term:%d] %s", s.name, s.Term(), fmt.Sprintln(v...))
	}
}

func (s *server) traceln(v ...interface{}) {
	if logLevel > Trace {
		tracef("[%s] %s", s.name, fmt.Sprintln(v...))
	}
}
