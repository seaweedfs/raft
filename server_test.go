package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"
)

//--------------------------------------
// Request Vote
//--------------------------------------

// Ensure that we can request a vote from a server that has not voted.
func TestServerRequestVote(t *testing.T) {
	server := newTestServer("1", &testTransporter{})

	server.Start()
	if _, err := server.Do(&DefaultJoinCommand{Name: server.Name()}); err != nil {
		t.Fatalf("Server %s unable to join: %v", server.Name(), err)
	}

	defer server.Stop()
	// Use lastLogIndex=2 to account for the NOP entry that leaderLoop
	// commits asynchronously after self-join.
	resp := server.RequestVote(newRequestVoteRequest(1, "foo", 2, 0, false))
	if resp.Term != 1 || !resp.VoteGranted {
		t.Fatalf("Invalid request vote response: %v/%v", resp.Term, resp.VoteGranted)
	}
}

// // Ensure that a vote request is denied if it comes from an old term.
func TestServerRequestVoteDeniedForStaleTerm(t *testing.T) {
	s := newTestServer("1", &testTransporter{})

	s.Start()
	if _, err := s.Do(&DefaultJoinCommand{Name: s.Name()}); err != nil {
		t.Fatalf("Server %s unable to join: %v", s.Name(), err)
	}

	// Bump term to 2 through the event loop via AppendEntries from a
	// "leader" at term 2. This avoids a data race from directly writing
	// s.currentTerm while the event loop goroutine reads it.
	s.AppendEntries(newAppendEntriesRequest(2, 0, 0, 0, "ldr", []*LogEntry{}))

	defer s.Stop()
	resp := s.RequestVote(newRequestVoteRequest(1, "foo", 1, 0, false))
	if resp.Term != 2 || resp.VoteGranted {
		t.Fatalf("Invalid request vote response: %v/%v", resp.Term, resp.VoteGranted)
	}
	if s.Term() != 2 && s.State() != Follower {
		t.Fatalf("Server did not update term and demote: %v / %v", s.Term(), s.State())
	}
}

// Ensure that a vote request is denied if we've already voted for a different candidate.
func TestServerRequestVoteDeniedIfAlreadyVoted(t *testing.T) {
	s := newTestServer("1", &testTransporter{})

	s.Start()
	if _, err := s.Do(&DefaultJoinCommand{Name: s.Name()}); err != nil {
		t.Fatalf("Server %s unable to join: %v", s.Name(), err)
	}

	// Bump term to 2 through the event loop to avoid data race.
	s.AppendEntries(newAppendEntriesRequest(2, 0, 0, 0, "ldr", []*LogEntry{}))
	defer s.Stop()
	// Use lastLogIndex=2 to account for join + NOP entries.
	resp := s.RequestVote(newRequestVoteRequest(2, "foo", 2, 0, false))
	if resp.Term != 2 || !resp.VoteGranted {
		t.Fatalf("First vote should not have been denied")
	}
	resp = s.RequestVote(newRequestVoteRequest(2, "bar", 2, 0, false))
	if resp.Term != 2 || resp.VoteGranted {
		t.Fatalf("Second vote should have been denied")
	}
}

// Ensure that a vote request is approved if vote occurs in a new term.
func TestServerRequestVoteApprovedIfAlreadyVotedInOlderTerm(t *testing.T) {
	s := newTestServer("1", &testTransporter{})

	s.Start()
	if _, err := s.Do(&DefaultJoinCommand{Name: s.Name()}); err != nil {
		t.Fatalf("Server %s unable to join: %v", s.Name(), err)
	}

	// Bump term to 2 through the event loop to avoid data race.
	s.AppendEntries(newAppendEntriesRequest(2, 0, 0, 0, "ldr", []*LogEntry{}))
	defer s.Stop()
	resp := s.RequestVote(newRequestVoteRequest(2, "foo", 2, 1, false))
	if resp.Term != 2 || !resp.VoteGranted || s.VotedFor() != "foo" {
		t.Fatalf("First vote should not have been denied")
	}
	resp = s.RequestVote(newRequestVoteRequest(3, "bar", 2, 1, false))

	if resp.Term != 3 || !resp.VoteGranted || s.VotedFor() != "bar" {
		t.Fatalf("Second vote should have been approved")
	}
}

// Ensure that a vote request is denied if the log is out of date.
func TestServerRequestVoteDenyIfCandidateLogIsBehind(t *testing.T) {
	tmpLog := newLog()
	e0, _ := newLogEntry(tmpLog, nil, 1, 1, &testCommand1{Val: "foo", I: 20})
	e1, _ := newLogEntry(tmpLog, nil, 2, 1, &testCommand2{X: 100})
	e2, _ := newLogEntry(tmpLog, nil, 3, 2, &testCommand1{Val: "bar", I: 0})
	s := newTestServerWithLog("1", &testTransporter{}, []*LogEntry{e0, e1, e2})

	// start as a follower with term 2 and index 3
	s.Start()
	defer s.Stop()

	// request vote from term 3 with last log entry 2, 2
	resp := s.RequestVote(newRequestVoteRequest(3, "foo", 2, 2, false))
	if resp.Term != 3 || resp.VoteGranted {
		t.Fatalf("Stale index vote should have been denied [%v/%v]", resp.Term, resp.VoteGranted)
	}

	// request vote from term 2 with last log entry 2, 3
	resp = s.RequestVote(newRequestVoteRequest(2, "foo", 3, 2, false))
	if resp.Term != 3 || resp.VoteGranted {
		t.Fatalf("Stale term vote should have been denied [%v/%v]", resp.Term, resp.VoteGranted)
	}

	// request vote from term 3 with last log entry 2, 3
	resp = s.RequestVote(newRequestVoteRequest(3, "foo", 3, 2, false))
	if resp.Term != 3 || !resp.VoteGranted {
		t.Fatalf("Matching log vote should have been granted")
	}

	// request vote from term 3 with last log entry 2, 4
	resp = s.RequestVote(newRequestVoteRequest(3, "foo", 4, 2, false))
	if resp.Term != 3 || !resp.VoteGranted {
		t.Fatalf("Ahead-of-log vote should have been granted")
	}
}

// A granted pre-vote never changes the voter's term or recorded vote.
func TestServerPrevoteDoesNotMutateVoter(t *testing.T) {
	s := newTestServer("1", &testTransporter{})
	s.SetElectionTimeout(5 * time.Second)

	s.Start()
	defer s.Stop()

	term := s.Term()
	resp := s.RequestVote(newRequestVoteRequest(term+1, "foo", 10, 2, true))
	if !resp.VoteGranted {
		t.Fatalf("Pre-vote should have been granted: %v/%v", resp.Term, resp.VoteGranted)
	}
	if s.Term() != term || s.VotedFor() == "foo" {
		t.Fatalf("Pre-vote mutated voter state: term %v votedFor %v", s.Term(), s.VotedFor())
	}
}

// While a live leader was heard from within the election timeout, a pre-vote
// is denied and the term is not adopted — the disruptive-server case: an
// isolated node that rejoins cannot depose the healthy leader.
func TestServerPrevoteDeniedWhileLeaderAlive(t *testing.T) {
	s := newTestServer("1", &testTransporter{})
	s.SetElectionTimeout(5 * time.Second)

	s.Start()
	defer s.Stop()

	// A "leader" heartbeat at term 2.
	s.AppendEntries(newAppendEntriesRequest(2, 0, 0, 0, "ldr", []*LogEntry{}))

	resp := s.RequestVote(newRequestVoteRequest(3, "foo", 10, 2, true))
	if resp.VoteGranted {
		t.Fatal("Pre-vote should have been denied while the leader lease holds")
	}
	if s.Term() != 2 {
		t.Fatalf("Pre-vote must not adopt the candidate's term: %v", s.Term())
	}

	// Once the leader goes quiet past the election timeout, pre-votes are
	// granted again so a real election can still happen.
	sv := s.(*server)
	sv.mutex.Lock()
	sv.lastLeaderContact = time.Now().Add(-time.Hour)
	sv.mutex.Unlock()

	resp = s.RequestVote(newRequestVoteRequest(3, "foo", 10, 2, true))
	if !resp.VoteGranted {
		t.Fatal("Pre-vote should have been granted after the leader lease expired")
	}
	if s.Term() != 2 {
		t.Fatalf("Pre-vote must not adopt the candidate's term: %v", s.Term())
	}
}

// A server that restarts from a saved log may be the leader its peers still
// wait on, so it campaigns after a few missed heartbeats, not a full election
// timeout.
func TestServerResumedCampaignsAfterMissedHeartbeats(t *testing.T) {
	prevotes := make(chan *RequestVoteRequest, 8)
	transporter := &testTransporter{}
	transporter.sendVoteRequestFunc = func(s Server, peer *Peer, req *RequestVoteRequest) *RequestVoteResponse {
		prevotes <- req
		return newRequestVoteResponse(s.Term(), false)
	}
	e0, _ := newLogEntry(newLog(), nil, 1, 1, &testCommand1{Val: "foo", I: 20})
	s := newTestServerWithLog("1", transporter, []*LogEntry{e0})
	writeTestConf(s, "2")
	s.SetHeartbeatInterval(10 * time.Millisecond)
	s.SetElectionTimeout(5 * time.Second)

	s.Init()
	s.AddPeer("2", "")
	s.Start()
	defer s.Stop()

	select {
	case req := <-prevotes:
		if !req.Prevote {
			t.Fatalf("First request of a resumed server should be a pre-vote: %+v", req)
		}
	case <-time.After(time.Second):
		t.Fatal("Resumed server did not campaign within a second")
	}
}

// A resumed server that starts with only some of the peers of its last run
// waits the full election timeout before campaigning rather than count a
// quorum among the few it knows.
func TestServerResumedWithPeersAddedAfterStartWaitsElectionTimeout(t *testing.T) {
	prevotes := make(chan time.Time, 8)
	transporter := &testTransporter{}
	transporter.sendVoteRequestFunc = func(s Server, peer *Peer, req *RequestVoteRequest) *RequestVoteResponse {
		prevotes <- time.Now()
		return newRequestVoteResponse(s.Term(), false)
	}
	e0, _ := newLogEntry(newLog(), nil, 1, 1, &testCommand1{Val: "foo", I: 20})
	s := newTestServerWithLog("1", transporter, []*LogEntry{e0})
	writeTestConf(s, "2", "3", "4", "5")
	s.SetHeartbeatInterval(10 * time.Millisecond)
	s.SetElectionTimeout(500 * time.Millisecond)

	s.Init()
	s.AddPeer("2", "")
	started := time.Now()
	s.Start()
	defer s.Stop()
	for _, name := range []string{"3", "4", "5"} {
		time.Sleep(50 * time.Millisecond)
		s.AddPeer(name, "")
	}

	select {
	case at := <-prevotes:
		if waited := at.Sub(started); waited < s.ElectionTimeout() {
			t.Fatalf("Server campaigned after %v, before its election timeout", waited)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Server did not campaign after its election timeout")
	}
}

// A pre-vote from our own leader past its term means it no longer leads: the
// follower denies it, forgets that leader and campaigns within a few
// heartbeats.
func TestServerFollowerTakesOverFromLeaderAskingForVote(t *testing.T) {
	prevotes := make(chan *RequestVoteRequest, 8)
	transporter := &testTransporter{}
	transporter.sendVoteRequestFunc = func(s Server, peer *Peer, req *RequestVoteRequest) *RequestVoteResponse {
		prevotes <- req
		return newRequestVoteResponse(s.Term(), false)
	}
	s := newTestServer("1", transporter)
	s.SetHeartbeatInterval(10 * time.Millisecond)
	s.SetElectionTimeout(5 * time.Second)

	s.Init()
	s.AddPeer("ldr", "")
	s.Start()
	defer s.Stop()

	e0, _ := newLogEntry(nil, nil, 1, 2, &testCommand1{Val: "foo", I: 20})
	s.AppendEntries(newAppendEntriesRequest(2, 0, 0, 0, "ldr", []*LogEntry{e0}))

	if resp := s.RequestVote(newRequestVoteRequest(2, "ldr", 1, 2, true)); resp.VoteGranted || s.Leader() != "ldr" {
		t.Fatalf("A stale pre-vote from the leader changed the follower: granted %v leader %q", resp.VoteGranted, s.Leader())
	}

	if resp := s.RequestVote(newRequestVoteRequest(3, "ldr", 1, 2, true)); resp.VoteGranted {
		t.Fatal("Pre-vote from the leader should be denied while its lease holds")
	}
	if s.Leader() != "" || s.Term() != 2 {
		t.Fatalf("Follower should forget the leader and keep its term: leader %q term %v", s.Leader(), s.Term())
	}

	select {
	case req := <-prevotes:
		if !req.Prevote || req.CandidateName != "1" {
			t.Fatalf("Follower should campaign with a pre-vote: %+v", req)
		}
	case <-time.After(time.Second):
		t.Fatal("Follower did not campaign within a second of its leader asking for a vote")
	}
}

// Followers asked to take over may campaign at the same time and split the
// vote, so one that is refused tries again soon, for an election timeout.
func TestServerRefusedTakeoverTriesAgainSoon(t *testing.T) {
	prevotes := make(chan time.Time, 64)
	transporter := &testTransporter{}
	transporter.sendVoteRequestFunc = func(s Server, peer *Peer, req *RequestVoteRequest) *RequestVoteResponse {
		prevotes <- time.Now()
		return newRequestVoteResponse(s.Term(), false)
	}
	s := newTestServer("1", transporter)
	s.SetHeartbeatInterval(10 * time.Millisecond)
	s.SetElectionTimeout(500 * time.Millisecond)

	s.Init()
	s.AddPeer("ldr", "")
	s.Start()
	defer s.Stop()

	e0, _ := newLogEntry(nil, nil, 1, 2, &testCommand1{Val: "foo", I: 20})
	s.AppendEntries(newAppendEntriesRequest(2, 0, 0, 0, "ldr", []*LogEntry{e0}))
	s.RequestVote(newRequestVoteRequest(3, "ldr", 1, 2, true))
	first := <-prevotes
	soon := 0
	for {
		last := first
		select {
		case last = <-prevotes:
		case <-time.After(5 * time.Second):
			t.Fatal("Candidate gave up")
		}
		if last.Sub(first) > s.ElectionTimeout() {
			break
		}
		soon++
	}
	if soon < 3 {
		t.Fatalf("Candidate tried again %d times within an election timeout", soon)
	}
	select {
	case <-prevotes:
		t.Fatal("Candidate still hurries after an election timeout")
	case <-time.After(200 * time.Millisecond):
	}
}

// A pre-vote only tells a follower its leader is gone when it names the
// leader the follower knows; with no leader known it changes nothing.
func TestServerPrevoteWithoutKnownLeaderKeepsElectionTimeout(t *testing.T) {
	prevotes := make(chan time.Time, 8)
	transporter := &testTransporter{}
	transporter.sendVoteRequestFunc = func(s Server, peer *Peer, req *RequestVoteRequest) *RequestVoteResponse {
		prevotes <- time.Now()
		return newRequestVoteResponse(s.Term(), false)
	}
	e0, _ := newLogEntry(newLog(), nil, 1, 1, &testCommand1{Val: "foo", I: 20})
	s := newTestServerWithLog("1", transporter, []*LogEntry{e0})
	s.SetHeartbeatInterval(10 * time.Millisecond)
	s.SetElectionTimeout(500 * time.Millisecond)

	s.Init()
	s.AddPeer("2", "")
	started := time.Now()
	s.Start()
	defer s.Stop()
	s.RequestVote(newRequestVoteRequest(s.Term()+1, "", 1, 1, true))

	select {
	case at := <-prevotes:
		if waited := at.Sub(started); waited < s.ElectionTimeout() {
			t.Fatalf("Server campaigned after %v, before its election timeout", waited)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Server did not campaign after its election timeout")
	}
}

// A follower that may not know all its peers, because one changed within an
// election timeout or one of its last run is missing, does not hurry its
// campaign on its leader's pre-vote.
func TestServerFollowerWithIncompletePeersKeepsElectionTimeout(t *testing.T) {
	for name, setup := range map[string]func(s Server){
		"peer added after Start": func(s Server) {
			s.Init()
			s.AddPeer("ldr", "")
			s.Start()
			s.AddPeer("3", "")
		},
		"saved peer missing at Start": func(s Server) {
			writeTestConf(s, "ldr", "3")
			s.Init()
			s.AddPeer("ldr", "")
			s.Start()
		},
	} {
		t.Run(name, func(t *testing.T) {
			prevotes := make(chan time.Time, 8)
			transporter := &testTransporter{}
			transporter.sendVoteRequestFunc = func(s Server, peer *Peer, req *RequestVoteRequest) *RequestVoteResponse {
				prevotes <- time.Now()
				return newRequestVoteResponse(s.Term(), false)
			}
			s := newTestServer("1", transporter)
			s.SetHeartbeatInterval(10 * time.Millisecond)
			s.SetElectionTimeout(500 * time.Millisecond)
			setup(s)
			defer s.Stop()

			e0, _ := newLogEntry(nil, nil, 1, 2, &testCommand1{Val: "foo", I: 20})
			s.AppendEntries(newAppendEntriesRequest(2, 0, 0, 0, "ldr", []*LogEntry{e0}))
			heard := time.Now()
			s.RequestVote(newRequestVoteRequest(3, "ldr", 1, 2, true))

			select {
			case at := <-prevotes:
				if waited := at.Sub(heard); waited < s.ElectionTimeout() {
					t.Fatalf("Server campaigned %v after its leader, before its election timeout", waited)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Server did not campaign after its election timeout")
			}
		})
	}
}

// A leader that is killed and restarts at once is replaced by one of the
// servers that kept running within a few heartbeats, well inside the election
// timeout.
func TestServerRestartedLeaderReplacedSoon(t *testing.T) {
	testLeaderReplacedSoon(t, true)
}

// So is a leader that stops and stays away.
func TestServerStoppedLeaderReplacedSoon(t *testing.T) {
	testLeaderReplacedSoon(t, false)
}

func testLeaderReplacedSoon(t *testing.T, killedAndRestarted bool) {
	var mu sync.Mutex
	lookup := map[string]Server{}
	leaders := map[string]string{}
	peer := func(name string) Server {
		mu.Lock()
		defer mu.Unlock()
		return lookup[name]
	}
	transporter := &testTransporter{}
	transporter.sendVoteRequestFunc = func(s Server, p *Peer, req *RequestVoteRequest) *RequestVoteResponse {
		if killedAndRestarted && s.State() == Stopped {
			return nil
		}
		if to := peer(p.Name); to != nil {
			return to.RequestVote(req)
		}
		return nil
	}
	transporter.sendAppendEntriesRequestFunc = func(s Server, p *Peer, req *AppendEntriesRequest) *AppendEntriesResponse {
		if to := peer(p.Name); to != nil {
			return to.AppendEntries(req)
		}
		return nil
	}

	const electionTimeout = 5 * time.Second
	names := []string{"1", "2", "3"}
	start := func(s Server) {
		s.SetElectionTimeout(electionTimeout)
		s.SetHeartbeatInterval(20 * time.Millisecond)
		mu.Lock()
		lookup[s.Name()] = s
		mu.Unlock()
		s.AddEventListener(LeaderChangeEventType, func(e Event) {
			mu.Lock()
			leaders[s.Name()] = e.Value().(string)
			mu.Unlock()
		})
		s.Init()
		for _, name := range names {
			s.AddPeer(name, "")
		}
		s.Start()
	}
	e0, _ := newLogEntry(newLog(), nil, 1, 1, &testCommand1{Val: "foo", I: 20})
	for _, name := range names {
		s := newTestServerWithLog(name, transporter, []*LogEntry{e0})
		writeTestConf(s, names...)
		start(s)
	}
	defer func() {
		for _, name := range names {
			peer(name).Stop()
		}
	}()

	leaderOf := func() Server {
		for _, name := range names {
			if s := peer(name); s.State() == Leader {
				return s
			}
		}
		return nil
	}
	waitForLeader := func(within time.Duration) Server {
		t.Helper()
		deadline := time.Now().Add(within)
		for {
			if s := leaderOf(); s != nil {
				return s
			}
			if time.Now().After(deadline) {
				t.Fatalf("No leader within %v", within)
			}
			time.Sleep(time.Millisecond)
		}
	}

	old := waitForLeader(2 * electionTimeout)
	old.Do(&testCommand1{Val: "bar", I: 1})
	knowsOld := func(name string) bool {
		mu.Lock()
		defer mu.Unlock()
		return leaders[name] == old.Name()
	}
	for _, name := range names {
		for deadline := time.Now().Add(time.Second); !knowsOld(name); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%s did not learn leader %s", name, old.Name())
			}
		}
	}
	old.Stop()
	stoppedAt := time.Now()
	if killedAndRestarted {
		start(newTestServerWithPath(old.Name(), transporter, old.Path()))
	}

	leader := waitForLeader(electionTimeout / 2)
	if leader.Name() == old.Name() {
		t.Fatalf("The restarted server led again; a server that kept running should take over")
	}
	t.Logf("%s took over from %s in %v", leader.Name(), old.Name(), time.Since(stoppedAt))
}

// A pre-vote under a term that is not newer than ours is denied.
func TestServerPrevoteDeniedOnStaleTerm(t *testing.T) {
	tmpLog := newLog()
	e0, _ := newLogEntry(tmpLog, nil, 1, 1, &testCommand1{Val: "foo", I: 20})
	e1, _ := newLogEntry(tmpLog, nil, 2, 1, &testCommand2{X: 100})
	s := newTestServerWithLog("1", &testTransporter{}, []*LogEntry{e0, e1})
	s.SetElectionTimeout(5 * time.Second)

	s.Start()
	defer s.Stop()

	resp := s.RequestVote(newRequestVoteRequest(s.Term(), "foo", 10, 2, true))
	if resp.VoteGranted {
		t.Fatal("Pre-vote at the current term should have been denied")
	}
}

// A pre-vote is denied if the candidate's log is behind ours.
func TestServerPrevoteDenyIfCandidateLogIsBehind(t *testing.T) {
	tmpLog := newLog()
	e0, _ := newLogEntry(tmpLog, nil, 1, 1, &testCommand1{Val: "foo", I: 20})
	e1, _ := newLogEntry(tmpLog, nil, 2, 1, &testCommand2{X: 100})
	e2, _ := newLogEntry(tmpLog, nil, 3, 2, &testCommand1{Val: "bar", I: 0})
	s := newTestServerWithLog("1", &testTransporter{}, []*LogEntry{e0, e1, e2})
	s.SetElectionTimeout(5 * time.Second)

	s.Start()
	defer s.Stop()

	resp := s.RequestVote(newRequestVoteRequest(3, "foo", 2, 2, true))
	if resp.VoteGranted {
		t.Fatal("Pre-vote with a stale log should have been denied")
	}
}

func TestProcessVoteResponse(t *testing.T) {
	// server Term: 0, status: Leader
	// response Term : 1, granted
	// Expectation: not success
	// Server Term 1 status:Leader
	server := &server{}
	server.eventDispatcher = newEventDispatcher(server)
	server.currentTerm = 0
	server.state = Leader
	response := &RequestVoteResponse{
		VoteGranted: true,
		Term:        1,
	}
	if success := server.processVoteResponse(response, false); success {
		t.Fatal("Process should fail if the resp's term is larger than server's")
	}
	if server.state != Follower {
		t.Fatal("Server should stepdown")
	}

	// server Term: 1, status: Follower
	// response Term: 2, granted
	// Expectation: not success
	response.Term = 2
	if success := server.processVoteResponse(response, false); success {
		t.Fatal("Process should fail if the resp's term is larger than server's")
	}
	if server.state != Follower {
		t.Fatal("Server should still be Follower")
	}

	server.currentTerm = 2
	// server Term: 2, status: Follower
	// response Term: 2
	// Expectation: success
	if success := server.processVoteResponse(response, false); !success {
		t.Fatal("Process should success if the server's term is larger than resp's")
	}

}

// A pre-vote grant counts even when the voter replies at a newer term —
// voters without PreVote support record a real vote at the campaign term —
// while a denial at a newer term still steps the candidate down.
func TestProcessVoteResponsePrevote(t *testing.T) {
	// server Term: 0, status: Candidate
	// response Term: 1, granted
	// Expectation: success, term and state unchanged
	server := &server{}
	server.eventDispatcher = newEventDispatcher(server)
	server.currentTerm = 0
	server.state = Candidate
	response := &RequestVoteResponse{
		VoteGranted: true,
		Term:        1,
	}
	if success := server.processVoteResponse(response, true); !success {
		t.Fatal("Pre-vote grant should count even if the resp's term is larger than server's")
	}
	if server.state != Candidate || server.currentTerm != 0 {
		t.Fatal("Pre-vote grant should not change the server's term or state")
	}

	// server Term: 0, status: Candidate
	// response Term: 1, denied
	// Expectation: not success, step down to the newer term
	response.VoteGranted = false
	if success := server.processVoteResponse(response, true); success {
		t.Fatal("Pre-vote denial should fail if the resp's term is larger than server's")
	}
	if server.state != Follower || server.currentTerm != 1 {
		t.Fatal("Pre-vote denial at a newer term should step the server down")
	}
}

// //--------------------------------------
// // Promotion
// //--------------------------------------

// // Ensure that we can self-promote a server to candidate, obtain votes and become a fearless leader.
func TestServerPromoteSelf(t *testing.T) {
	e0, _ := newLogEntry(newLog(), nil, 1, 1, &testCommand1{Val: "foo", I: 20})
	s := newTestServerWithLog("1", &testTransporter{}, []*LogEntry{e0})

	// start as a follower
	s.Start()
	defer s.Stop()

	// The wait before a follower puts itself forward is randomised between one
	// and two election timeouts, and the vote it grants itself still has to be
	// counted, so wait for the outcome rather than for a fixed stretch of time.
	deadline := time.Now().Add(5 * time.Second)
	for s.State() != Leader {
		if time.Now().After(deadline) {
			t.Fatalf("Server self-promotion failed: %v", s.State())
		}
		time.Sleep(time.Millisecond)
	}
}

// A leader that self-elected on a tiny election timeout must pick up the
// restored timeout for its quorum checks instead of ticking at the tiny one.
func TestServerLeaderQuorumCheckFollowsElectionTimeout(t *testing.T) {
	checks := &quorumCheckCounter{name: "leader-timer"}
	logger.SetOutput(checks)
	SetLogLevel(Trace)
	defer func() {
		SetLogLevel(0)
		logger.SetOutput(os.Stdout)
	}()

	for _, tc := range []struct {
		name     string
		timeouts []time.Duration
		min, max int
	}{
		{name: "restored", timeouts: []time.Duration{50 * time.Millisecond}, min: 1, max: 30},
		{name: "disabled", timeouts: []time.Duration{0}, min: 0, max: 0},
		{name: "re-enabled", timeouts: []time.Duration{0, 50 * time.Millisecond}, min: 1, max: 30},
		{name: "shortened", timeouts: []time.Duration{time.Hour, 50 * time.Millisecond}, min: 1, max: 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e0, _ := newLogEntry(newLog(), nil, 1, 1, &testCommand1{Val: "foo", I: 20})
			s := newTestServerWithLog("leader-timer", &testTransporter{}, []*LogEntry{e0})
			s.SetElectionTimeout(time.Millisecond)
			initial := checks.count()
			s.Start()
			defer s.Stop()

			deadline := time.Now().Add(5 * time.Second)
			for s.State() != Leader || checks.count() == initial {
				if time.Now().After(deadline) {
					t.Fatalf("Server did not self-promote and check quorum: %v", s.State())
				}
				time.Sleep(time.Millisecond)
			}
			for _, timeout := range tc.timeouts {
				s.SetElectionTimeout(timeout)
				time.Sleep(20 * time.Millisecond)
			}

			before := checks.count()
			time.Sleep(300 * time.Millisecond)
			if n := checks.count() - before; n < tc.min || n > tc.max {
				t.Fatalf("leader ran %d quorum checks in 300ms after election timeouts %v", n, tc.timeouts)
			}
		})
	}
}

// A pending quorum check that fires after the election timeout was set to
// zero must not run a zero-window check and depose a healthy leader.
func TestServerLeaderKeepsLeadershipWhenElectionTimeoutDisabled(t *testing.T) {
	lookup := map[string]Server{}
	transporter := &testTransporter{}
	transporter.sendVoteRequestFunc = func(s Server, peer *Peer, req *RequestVoteRequest) *RequestVoteResponse {
		return lookup[peer.Name].RequestVote(req)
	}
	transporter.sendAppendEntriesRequestFunc = func(s Server, peer *Peer, req *AppendEntriesRequest) *AppendEntriesResponse {
		return lookup[peer.Name].AppendEntries(req)
	}

	e0, _ := newLogEntry(newLog(), nil, 1, 1, &testCommand1{Val: "foo", I: 20})
	var servers []Server
	for _, name := range []string{"1", "2", "3"} {
		s := newTestServerWithLog(name, transporter, []*LogEntry{e0})
		s.SetElectionTimeout(testElectionTimeout)
		s.SetHeartbeatInterval(testHeartbeatInterval)
		lookup[name] = s
		servers = append(servers, s)
	}
	for _, s := range servers {
		for _, peer := range servers {
			s.AddPeer(peer.Name(), "")
		}
	}
	for _, s := range servers {
		s.Start()
		defer s.Stop()
	}

	var leader Server
	deadline := time.Now().Add(10 * time.Second)
	for leader == nil {
		if time.Now().After(deadline) {
			t.Fatal("No leader elected")
		}
		time.Sleep(time.Millisecond)
		for _, s := range servers {
			if s.State() == Leader {
				leader = s
			}
		}
	}

	leader.SetElectionTimeout(0)
	time.Sleep(3 * testElectionTimeout)
	if leader.State() != Leader {
		t.Fatalf("Leader stepped down after its election timeout was disabled: %v", leader.State())
	}
}

type quorumCheckCounter struct {
	name string
	mu   sync.Mutex
	n    int
}

func (c *quorumCheckCounter) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte("["+c.name+" ")) && bytes.Contains(p, []byte("check.quorum.active")) {
		c.mu.Lock()
		c.n++
		c.mu.Unlock()
	}
	return len(p), nil
}

func (c *quorumCheckCounter) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

//Ensure that we can promote a server within a cluster to a leader.
func TestServerPromote(t *testing.T) {
	lookup := map[string]Server{}
	transporter := &testTransporter{}
	transporter.sendVoteRequestFunc = func(s Server, peer *Peer, req *RequestVoteRequest) *RequestVoteResponse {
		return lookup[peer.Name].RequestVote(req)
	}
	transporter.sendAppendEntriesRequestFunc = func(s Server, peer *Peer, req *AppendEntriesRequest) *AppendEntriesResponse {
		return lookup[peer.Name].AppendEntries(req)
	}
	servers := newTestCluster([]string{"1", "2", "3"}, transporter, lookup)

	servers[0].Start()
	servers[1].Start()
	servers[2].Start()

	time.Sleep(2 * testElectionTimeout)

	if servers[0].State() != Leader && servers[1].State() != Leader && servers[2].State() != Leader {
		t.Fatalf("No leader elected: (%s, %s, %s)", servers[0].State(), servers[1].State(), servers[2].State())
	}
	for _, s := range servers {
		s.Stop()
	}
}

// A follower cut off for several election timeouts must keep its term flat —
// it only ever pre-votes — and rejoining must leave the leader, the term and
// write availability untouched.
func TestServerPrevotePartitionedRejoinKeepsLeader(t *testing.T) {
	lookup := map[string]Server{}
	var mu sync.Mutex
	blocked := map[string]bool{}
	cut := func(name string) bool {
		mu.Lock()
		defer mu.Unlock()
		return blocked[name]
	}

	transporter := &testTransporter{}
	transporter.sendVoteRequestFunc = func(s Server, peer *Peer, req *RequestVoteRequest) *RequestVoteResponse {
		if cut(s.Name()) || cut(peer.Name) {
			return nil
		}
		return lookup[peer.Name].RequestVote(req)
	}
	transporter.sendAppendEntriesRequestFunc = func(s Server, peer *Peer, req *AppendEntriesRequest) *AppendEntriesResponse {
		if cut(s.Name()) || cut(peer.Name) {
			return nil
		}
		return lookup[peer.Name].AppendEntries(req)
	}

	// Distinct names matter here, so the cluster is built by hand rather
	// than through newTestCluster.
	e0, _ := newLogEntry(newLog(), nil, 1, 1, &testCommand1{Val: "foo", I: 20})
	var servers []Server
	for _, name := range []string{"1", "2", "3"} {
		s := newTestServerWithLog(name, transporter, []*LogEntry{e0})
		s.SetElectionTimeout(testElectionTimeout)
		s.SetHeartbeatInterval(testHeartbeatInterval)
		lookup[name] = s
		servers = append(servers, s)
	}
	for _, s := range servers {
		s.Start()
		defer s.Stop()
		for _, peer := range servers {
			s.AddPeer(peer.Name(), "")
		}
	}

	waitFor := func(cond func() bool, what string) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				states := ""
				for _, s := range servers {
					states += fmt.Sprintf(" %s=%s@%v", s.Name(), s.State(), s.Term())
				}
				t.Fatalf("Timed out waiting for %s —%s", what, states)
			}
			time.Sleep(time.Millisecond)
		}
	}
	leaderOf := func() Server {
		for _, s := range servers {
			if s.State() == Leader {
				return s
			}
		}
		return nil
	}

	waitFor(func() bool { return leaderOf() != nil }, "a leader to be elected")
	leader := leaderOf()

	var isolated Server
	for _, s := range servers {
		if s.Name() != leader.Name() {
			isolated = s
		}
	}
	isolatedTerm := isolated.Term()
	mu.Lock()
	blocked[isolated.Name()] = true
	mu.Unlock()

	// Several election timeouts without contact: only pre-votes go out, so
	// the term cannot grow and no real election can depose the leader.
	time.Sleep(5 * testElectionTimeout)
	if got := isolated.Term(); got != isolatedTerm {
		t.Fatalf("Isolated server inflated its term: %v -> %v", isolatedTerm, got)
	}

	mu.Lock()
	delete(blocked, isolated.Name())
	mu.Unlock()

	// Heartbeats resume: the ex-isolated node leaves candidacy, the cluster
	// converges on exactly one leader, and it still takes writes. The winner
	// may be the rejoined node itself if the old leader stalled for a full
	// election timeout.
	waitFor(func() bool { return isolated.State() != Candidate }, "rejoined server to settle")
	leaders := func() int {
		n := 0
		for _, s := range servers {
			if s.State() == Leader {
				n++
			}
		}
		return n
	}
	waitFor(func() bool { return leaders() == 1 }, "the cluster to settle on one leader")
	if _, err := leaderOf().Do(&testCommand1{Val: "bar", I: 1}); err != nil {
		t.Fatalf("Write after rejoin failed: %v", err)
	}
}

//--------------------------------------
// Append Entries
//--------------------------------------

// Ensure we can append entries to a server.
func TestServerAppendEntries(t *testing.T) {
	s := newTestServer("1", &testTransporter{})

	s.SetHeartbeatInterval(time.Second * 10)
	s.Start()
	defer s.Stop()

	// Append single entry.
	e, _ := newLogEntry(nil, nil, 1, 1, &testCommand1{Val: "foo", I: 10})
	entries := []*LogEntry{e}
	resp := s.AppendEntries(newAppendEntriesRequest(1, 0, 0, 0, "ldr", entries))
	if resp.Term() != 1 || !resp.Success() {
		t.Fatalf("AppendEntries failed: %v/%v", resp.Term(), resp.Success())
	}
	if index, term := s.(*server).log.commitInfo(); index != 0 || term != 0 {
		t.Fatalf("Invalid commit info [IDX=%v, TERM=%v]", index, term)
	}

	// Append multiple entries + commit the last one.
	e1, _ := newLogEntry(nil, nil, 2, 1, &testCommand1{Val: "bar", I: 20})
	e2, _ := newLogEntry(nil, nil, 3, 1, &testCommand1{Val: "baz", I: 30})
	entries = []*LogEntry{e1, e2}
	resp = s.AppendEntries(newAppendEntriesRequest(1, 1, 1, 1, "ldr", entries))
	if resp.Term() != 1 || !resp.Success() {
		t.Fatalf("AppendEntries failed: %v/%v", resp.Term(), resp.Success())
	}
	if index, term := s.(*server).log.commitInfo(); index != 1 || term != 1 {
		t.Fatalf("Invalid commit info [IDX=%v, TERM=%v]", index, term)
	}

	// Send zero entries and commit everything.
	resp = s.AppendEntries(newAppendEntriesRequest(2, 3, 1, 3, "ldr", []*LogEntry{}))
	if resp.Term() != 2 || !resp.Success() {
		t.Fatalf("AppendEntries failed: %v/%v", resp.Term(), resp.Success())
	}
	if index, term := s.(*server).log.commitInfo(); index != 3 || term != 1 {
		t.Fatalf("Invalid commit info [IDX=%v, TERM=%v]", index, term)
	}
}

//Ensure that entries with stale terms are rejected.
func TestServerAppendEntriesWithStaleTermsAreRejected(t *testing.T) {
	s := newTestServer("1", &testTransporter{})

	s.Start()

	defer s.Stop()
	// Bump term to 2 through the event loop to avoid data race.
	s.AppendEntries(newAppendEntriesRequest(2, 0, 0, 0, "ldr", []*LogEntry{}))

	// Append single entry at stale term 1 — should be rejected.
	e, _ := newLogEntry(nil, nil, 1, 1, &testCommand1{Val: "foo", I: 10})
	entries := []*LogEntry{e}
	resp := s.AppendEntries(newAppendEntriesRequest(1, 0, 0, 0, "ldr", entries))
	if resp.Term() != 2 || resp.Success() {
		t.Fatalf("AppendEntries should have failed: %v/%v", resp.Term(), resp.Success())
	}
	if index, term := s.(*server).log.commitInfo(); index != 0 || term != 0 {
		t.Fatalf("Invalid commit info [IDX=%v, TERM=%v]", index, term)
	}
}

// Ensure that we reject entries if the commit log is different.
func TestServerAppendEntriesRejectedIfAlreadyCommitted(t *testing.T) {
	s := newTestServer("1", &testTransporter{})
	s.Start()
	defer s.Stop()

	// Append single entry + commit.
	e1, _ := newLogEntry(nil, nil, 1, 1, &testCommand1{Val: "foo", I: 10})
	e2, _ := newLogEntry(nil, nil, 2, 1, &testCommand1{Val: "foo", I: 15})
	entries := []*LogEntry{e1, e2}
	resp := s.AppendEntries(newAppendEntriesRequest(1, 0, 0, 2, "ldr", entries))
	if resp.Term() != 1 || !resp.Success() {
		t.Fatalf("AppendEntries failed: %v/%v", resp.Term(), resp.Success())
	}

	// Append entry again (post-commit).
	e, _ := newLogEntry(nil, nil, 2, 1, &testCommand1{Val: "bar", I: 20})
	entries = []*LogEntry{e}
	resp = s.AppendEntries(newAppendEntriesRequest(1, 2, 1, 1, "ldr", entries))
	if resp.Term() != 1 || resp.Success() {
		t.Fatalf("AppendEntries should have failed: %v/%v", resp.Term(), resp.Success())
	}
}

// Ensure that we uncommitted entries are rolled back if new entries overwrite them.
func TestServerAppendEntriesOverwritesUncommittedEntries(t *testing.T) {
	s := newTestServer("1", &testTransporter{})
	s.Start()
	defer s.Stop()

	entry1, _ := newLogEntry(s.(*server).log, nil, 1, 1, &testCommand1{Val: "foo", I: 10})
	entry2, _ := newLogEntry(s.(*server).log, nil, 2, 1, &testCommand1{Val: "foo", I: 15})
	entry3, _ := newLogEntry(s.(*server).log, nil, 2, 2, &testCommand1{Val: "bar", I: 20})

	// Append single entry + commit.
	entries := []*LogEntry{entry1, entry2}
	resp := s.AppendEntries(newAppendEntriesRequest(1, 0, 0, 1, "ldr", entries))
	if resp.Term() != 1 || !resp.Success() || s.(*server).log.commitIndex != 1 {
		t.Fatalf("AppendEntries failed: %v/%v", resp.Term(), resp.Success())
	}

	for i, entry := range s.(*server).log.entries {
		if entry.Term() != entries[i].Term() || entry.Index() != entries[i].Index() || !bytes.Equal(entry.Command(), entries[i].Command()) {
			t.Fatalf("AppendEntries failed: %v/%v", resp.Term(), resp.Success())
		}
	}

	// Append entry that overwrites the second (uncommitted) entry.
	entries = []*LogEntry{entry3}
	resp = s.AppendEntries(newAppendEntriesRequest(2, 1, 1, 2, "ldr", entries))
	if resp.Term() != 2 || !resp.Success() || s.(*server).log.commitIndex != 2 {
		t.Fatalf("AppendEntries should have succeeded: %v/%v", resp.Term(), resp.Success())
	}

	entries = []*LogEntry{entry1, entry3}
	for i, entry := range s.(*server).log.entries {
		if entry.Term() != entries[i].Term() || entry.Index() != entries[i].Index() || !bytes.Equal(entry.Command(), entries[i].Command()) {
			t.Fatalf("AppendEntries failed: %v/%v", resp.Term(), resp.Success())
		}
	}
}

//--------------------------------------
// Command Execution
//--------------------------------------

// Ensure that a follower cannot execute a command.
func TestServerDenyCommandExecutionWhenFollower(t *testing.T) {
	s := newTestServer("1", &testTransporter{})
	s.Start()
	defer s.Stop()
	var err error
	if _, err = s.Do(&testCommand1{Val: "foo", I: 10}); err != NotLeaderError {
		t.Fatalf("Expected error: %v, got: %v", NotLeaderError, err)
	}
}

//--------------------------------------
// Recovery
//--------------------------------------

// Waits for a server to have committed up to an index. How long replication or
// an election takes is not a fixed quantity, so a test that expects one to have
// happened waits for it rather than for an interval that looks long enough.
//
// The wait is for at least the index, not exactly it: a further election adds
// another no-op, so pinning the number pins how many elections the run had, and
// what these tests are checking is that everyone caught up.
func waitForCommitIndex(t *testing.T, name string, s Server, want uint64) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for s.CommitIndex() < want {
		if time.Now().After(deadline) {
			t.Fatalf("%s commitIndex is invalid [%d/%d]", name, s.CommitIndex(), want)
		}
		time.Sleep(time.Millisecond)
	}
}

// Ensure that a follower cannot execute a command.
func TestServerRecoverFromPreviousLogAndConf(t *testing.T) {
	// Initialize the servers.
	var mutex sync.RWMutex
	servers := map[string]Server{}

	transporter := &testTransporter{}
	transporter.sendVoteRequestFunc = func(s Server, peer *Peer, req *RequestVoteRequest) *RequestVoteResponse {
		mutex.RLock()
		target := servers[peer.Name]
		mutex.RUnlock()

		b, _ := json.Marshal(req)
		clonedReq := &RequestVoteRequest{}
		json.Unmarshal(b, clonedReq)

		return target.RequestVote(clonedReq)
	}
	transporter.sendAppendEntriesRequestFunc = func(s Server, peer *Peer, req *AppendEntriesRequest) *AppendEntriesResponse {
		mutex.RLock()
		target := servers[peer.Name]
		mutex.RUnlock()

		b, _ := json.Marshal(req)
		clonedReq := &AppendEntriesRequest{}
		json.Unmarshal(b, clonedReq)

		return target.AppendEntries(clonedReq)
	}

	disTransporter := &testTransporter{}
	disTransporter.sendVoteRequestFunc = func(s Server, peer *Peer, req *RequestVoteRequest) *RequestVoteResponse {
		return nil
	}
	disTransporter.sendAppendEntriesRequestFunc = func(s Server, peer *Peer, req *AppendEntriesRequest) *AppendEntriesResponse {
		return nil
	}

	var names []string
	var paths = make(map[string]string)

	n := 5

	// add n servers
	for i := 1; i <= n; i++ {
		names = append(names, strconv.Itoa(i))
	}

	var leader Server
	for _, name := range names {
		s := newTestServer(name, transporter)

		mutex.Lock()
		servers[name] = s
		mutex.Unlock()
		paths[name] = s.Path()

		if name == "1" {
			leader = s
			s.SetHeartbeatInterval(testHeartbeatInterval)
			s.Start()
			time.Sleep(testHeartbeatInterval)
		} else {
			s.SetElectionTimeout(testElectionTimeout)
			s.SetHeartbeatInterval(testHeartbeatInterval)
			s.Start()
			time.Sleep(testHeartbeatInterval)
		}
		if _, err := leader.Do(&DefaultJoinCommand{Name: name}); err != nil {
			t.Fatalf("Unable to join server[%s]: %v", name, err)
		}

	}

	// commit some commands
	for i := 0; i < 10; i++ {
		if _, err := leader.Do(&testCommand2{X: 1}); err != nil {
			t.Fatalf("cannot commit command: %s", err.Error())
		}
	}

	// Everyone has to catch up before any of them is stopped: stopping the leader
	// first would leave the rest with nothing to catch up from.
	for _, name := range names {
		waitForCommitIndex(t, name, servers[name], 16)
	}
	for _, name := range names {
		servers[name].Stop()
	}

	for _, name := range names {
		// with old path and disable transportation
		s := newTestServerWithPath(name, disTransporter, paths[name])
		servers[name] = s

		s.Start()

		// should only commit to the last join command
		if s.CommitIndex() != 6 {
			t.Fatalf("%s recover phase 1 commitIndex is invalid [%d/%d]", name, s.CommitIndex(), 6)
		}

		// peer conf should be recovered
		if len(s.Peers()) != 4 {
			t.Fatalf("%s recover phase 1 peer failed! [%d/%d]", name, len(s.Peers()), 4)
		}
	}

	// let nodes talk to each other
	for _, name := range names {
		servers[name].SetTransporter(transporter)
	}

	// should commit to the previous index + 1(nop command when new leader elected)
	for _, name := range names {
		waitForCommitIndex(t, name, servers[name], 17)
	}
	for _, name := range names {
		servers[name].Stop()
	}
}

// Ensure that a server's currentTerm and votedFor survive a restart,
// preventing a double-vote in the same term that could cause split-brain.
func TestServerVoteStatePersistsAcrossRestart(t *testing.T) {
	s := newTestServer("1", &testTransporter{})
	serverPath := s.Path()

	s.Start()
	if _, err := s.Do(&DefaultJoinCommand{Name: s.Name()}); err != nil {
		t.Fatalf("Server %s unable to join: %v", s.Name(), err)
	}

	// Vote for candidate "A" at term 5.
	resp := s.RequestVote(newRequestVoteRequest(5, "A", 3, 5, false))
	if !resp.VoteGranted {
		t.Fatalf("Vote should have been granted to A")
	}
	if s.Term() != 5 {
		t.Fatalf("Term should be 5, got %v", s.Term())
	}
	if s.VotedFor() != "A" {
		t.Fatalf("VotedFor should be A, got %v", s.VotedFor())
	}

	// Simulate crash/restart: stop the server and create a new one
	// at the same path (preserving on-disk state).
	s.Stop()

	s2 := newTestServerWithPath("1", &testTransporter{}, serverPath)
	s2.Start()
	defer s2.Stop()

	// Verify term and votedFor survived the restart.
	if s2.Term() != 5 {
		t.Fatalf("After restart, term should be 5, got %v", s2.Term())
	}
	if s2.VotedFor() != "A" {
		t.Fatalf("After restart, votedFor should be A, got %v", s2.VotedFor())
	}

	// A second candidate "B" requests a vote at the same term 5.
	// This MUST be denied — granting it would allow two leaders in term 5.
	resp = s2.RequestVote(newRequestVoteRequest(5, "B", 3, 5, false))
	if resp.VoteGranted {
		t.Fatalf("Vote for B at term 5 should have been denied (already voted for A)")
	}

	// Voting for the SAME candidate "A" again at term 5 should still succeed.
	resp = s2.RequestVote(newRequestVoteRequest(5, "A", 3, 5, false))
	if !resp.VoteGranted {
		t.Fatalf("Re-vote for A at term 5 should have been granted")
	}

	// A vote at a HIGHER term should be granted (new term, new election).
	resp = s2.RequestVote(newRequestVoteRequest(6, "B", 3, 5, false))
	if !resp.VoteGranted {
		t.Fatalf("Vote for B at term 6 should have been granted")
	}
	if s2.VotedFor() != "B" {
		t.Fatalf("VotedFor should be B after term 6 vote, got %v", s2.VotedFor())
	}
}

// Ensure that currentTerm incremented during candidateLoop (without any log
// entries written) survives a restart. Without this, a restarted node could
// start an election at a stale term.
func TestServerTermPersistsWithoutLogEntries(t *testing.T) {
	s := newTestServer("1", &testTransporter{})
	serverPath := s.Path()

	s.Start()
	if _, err := s.Do(&DefaultJoinCommand{Name: s.Name()}); err != nil {
		t.Fatalf("Server %s unable to join: %v", s.Name(), err)
	}

	// Simulate receiving a vote request at a high term (no log entries at
	// this term will be written).
	resp := s.RequestVote(newRequestVoteRequest(100, "A", 3, 100, false))
	if !resp.VoteGranted {
		t.Fatalf("Vote should have been granted")
	}

	s.Stop()

	// Restart and verify the high term is preserved even though no log
	// entries exist at term 100.
	s2 := newTestServerWithPath("1", &testTransporter{}, serverPath)
	s2.Start()
	defer s2.Stop()

	if s2.Term() != 100 {
		t.Fatalf("After restart, term should be 100, got %v", s2.Term())
	}
}

//--------------------------------------
// Membership
//--------------------------------------

// Ensure that we can start a single server and append to its log.
func TestServerSingleNode(t *testing.T) {
	s := newTestServer("1", &testTransporter{})
	if s.State() != Stopped {
		t.Fatalf("Unexpected server state: %v", s.State())
	}

	s.Start()

	time.Sleep(testHeartbeatInterval)

	// Join the server to itself.
	if _, err := s.Do(&DefaultJoinCommand{Name: "1"}); err != nil {
		t.Fatalf("Unable to join: %v", err)
	}
	debugln("finish command")

	if s.State() != Leader {
		t.Fatalf("Unexpected server state: %v", s.State())
	}

	s.Stop()

	if s.State() != Stopped {
		t.Fatalf("Unexpected server state: %v", s.State())
	}
}

// Ensure that we can start multiple servers and determine a leader.
func TestServerMultiNode(t *testing.T) {
	// Initialize the servers.
	var mutex sync.RWMutex
	servers := map[string]Server{}

	transporter := &testTransporter{}
	transporter.sendVoteRequestFunc = func(s Server, peer *Peer, req *RequestVoteRequest) *RequestVoteResponse {
		mutex.RLock()
		target := servers[peer.Name]
		mutex.RUnlock()

		b, _ := json.Marshal(req)
		clonedReq := &RequestVoteRequest{}
		json.Unmarshal(b, clonedReq)

		c := make(chan *RequestVoteResponse)

		go func() {
			c <- target.RequestVote(clonedReq)
		}()

		select {
		case resp := <-c:
			return resp
		case <-time.After(time.Millisecond * 200):
			return nil
		}

	}
	transporter.sendAppendEntriesRequestFunc = func(s Server, peer *Peer, req *AppendEntriesRequest) *AppendEntriesResponse {
		mutex.RLock()
		target := servers[peer.Name]
		mutex.RUnlock()

		b, _ := json.Marshal(req)
		clonedReq := &AppendEntriesRequest{}
		json.Unmarshal(b, clonedReq)

		c := make(chan *AppendEntriesResponse)

		go func() {
			c <- target.AppendEntries(clonedReq)
		}()

		select {
		case resp := <-c:
			return resp
		case <-time.After(time.Millisecond * 200):
			return nil
		}
	}

	disTransporter := &testTransporter{}
	disTransporter.sendVoteRequestFunc = func(s Server, peer *Peer, req *RequestVoteRequest) *RequestVoteResponse {
		return nil
	}
	disTransporter.sendAppendEntriesRequestFunc = func(s Server, peer *Peer, req *AppendEntriesRequest) *AppendEntriesResponse {
		return nil
	}

	var names []string

	n := 5

	// add n servers
	for i := 1; i <= n; i++ {
		names = append(names, strconv.Itoa(i))
	}

	var leader Server
	for _, name := range names {
		s := newTestServer(name, transporter)
		defer s.Stop()

		mutex.Lock()
		servers[name] = s
		mutex.Unlock()

		if name == "1" {
			leader = s
			s.SetHeartbeatInterval(testHeartbeatInterval)
			s.Start()
			time.Sleep(testHeartbeatInterval)
		} else {
			s.SetElectionTimeout(testElectionTimeout)
			s.SetHeartbeatInterval(testHeartbeatInterval)
			s.Start()
			time.Sleep(testHeartbeatInterval)
		}
		if _, err := leader.Do(&DefaultJoinCommand{Name: name}); err != nil {
			t.Fatalf("Unable to join server[%s]: %v", name, err)
		}

	}
	time.Sleep(2 * testElectionTimeout)

	// Check that two peers exist on leader.
	mutex.RLock()
	if leader.MemberCount() != n {
		t.Fatalf("Expected member count to be %v, got %v", n, leader.MemberCount())
	}
	if servers["2"].State() == Leader || servers["3"].State() == Leader {
		t.Fatalf("Expected leader should be 1: 2=%v, 3=%v\n", servers["2"].State(), servers["3"].State())
	}
	mutex.RUnlock()

	for i := 0; i < 20; i++ {
		retry := 0
		fmt.Println("Round ", i)

		num := strconv.Itoa(i%(len(servers)) + 1)
		num_1 := strconv.Itoa((i+3)%(len(servers)) + 1)
		toStop := servers[num]
		toStop_1 := servers[num_1]

		// Stop the first server and wait for a re-election.
		time.Sleep(2 * testElectionTimeout)
		debugln("Disconnect ", toStop.Name())
		debugln("disconnect ", num, " ", num_1)
		toStop.SetTransporter(disTransporter)
		toStop_1.SetTransporter(disTransporter)
		time.Sleep(2 * testElectionTimeout)
		// Check that either server 2 or 3 is the leader now.
		//mutex.Lock()

		leader := 0

		for key, value := range servers {
			debugln("Play begin")
			if key != num && key != num_1 {
				if value.State() == Leader {
					debugln("Found leader")
					for i := 0; i < 10; i++ {
						debugln("[Test] do ", value.Name())
						if _, err := value.Do(&testCommand2{X: 1}); err != nil {
							break
						}
						debugln("[Test] Done")
					}
					debugln("Leader is ", value.Name(), " Index ", value.(*server).log.commitIndex)
				}
				debugln("Not Found leader")
			}
		}
		for {
			for key, value := range servers {
				if key != num && key != num_1 {
					if value.State() == Leader {
						leader++
					}
					debugln(value.Name(), " ", value.(*server).Term(), " ", value.State())
				}
			}

			if leader > 1 {
				if retry < 300 {
					debugln("retry")
					retry++
					leader = 0
					time.Sleep(2 * testElectionTimeout)
					continue
				}
				t.Fatalf("wrong leader number %v", leader)
			}
			if leader == 0 {
				if retry < 300 {
					retry++
					fmt.Println("retry 0")
					leader = 0
					time.Sleep(2 * testElectionTimeout)
					continue
				}
				t.Fatalf("wrong leader number %v", leader)
			}
			if leader == 1 {
				break
			}
		}

		//mutex.Unlock()

		toStop.SetTransporter(transporter)
		toStop_1.SetTransporter(transporter)
	}

}
