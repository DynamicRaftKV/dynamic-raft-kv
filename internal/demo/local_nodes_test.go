package demo

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/DynamicRaftKV/dynamic-raft-kv/internal/raft"
)

func TestLocalNodeChild(t *testing.T) {
	if os.Getenv("RAFTKV_SUPERVISOR_CHILD") != "1" {
		return
	}
	var id, address string
	for i, a := range os.Args {
		if i+1 < len(os.Args) {
			if a == "--node-id" {
				id = os.Args[i+1]
			}
			if a == "--http-addr" {
				address = os.Args[i+1]
			}
		}
	}
	_ = http.ListenAndServe(address, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _ = json.NewEncoder(w).Encode(raft.NodeStatus{ID: id}) }))
}

func TestLocalNodeOwnershipPortsAndReopen(t *testing.T) {
	root := t.TempDir()
	seed := filepath.Join(root, "seed.json")
	if err := os.WriteFile(seed, []byte(`{"peers":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	var wrapper string
	if runtime.GOOS == "windows" {
		src := filepath.Join(root, "child_stub.go")
		wrapper = filepath.Join(root, "child.exe")
		stub := `package main

import (
	"flag"
	"fmt"
	"net/http"
	"os"
)

func main() {
	id := flag.String("node-id", "", "")
	addr := flag.String("http-addr", "", "")
	flag.Bool("join", false, "")
	flag.String("cluster-config", "", "")
	flag.String("data-dir", "", "")
	flag.String("grpc-addr", "", "")
	flag.Parse()
	_ = http.ListenAndServe(*addr, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "{\"id\":%q}", *id)
	}))
	os.Exit(1)
}
`
		if err = os.WriteFile(src, []byte(stub), 0600); err != nil {
			t.Fatal(err)
		}
		if out, buildErr := exec.Command("go", "build", "-o", wrapper, src).CombinedOutput(); buildErr != nil {
			t.Fatalf("build windows test child: %v (%s)", buildErr, out)
		}
	} else {
		quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'" }
		wrapper = filepath.Join(root, "child.sh")
		if err = os.WriteFile(wrapper, []byte("#!/bin/sh\nRAFTKV_SUPERVISOR_CHILD=1 exec "+quote(exe)+" -test.run=^TestLocalNodeChild$ -- \"$@\"\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	dir := filepath.Join(root, "managed")
	m, err := OpenLocalNodes(wrapper, seed, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if duplicate, e := OpenLocalNodes(wrapper, seed, dir); e == nil {
		duplicate.Close()
		t.Fatal("two supervisors acquired directory")
	}
	a, err := m.Create()
	if err != nil {
		t.Fatal(err)
	}
	b, err := m.Create()
	if err != nil {
		t.Fatal(err)
	}
	if a.ID == b.ID || a.HTTPAddress == b.HTTPAddress || a.GRPCAddress == b.GRPCAddress || strings.TrimPrefix(a.HTTPAddress, "http://") == a.GRPCAddress {
		t.Fatal("duplicate identity or ports")
	}
	if err = m.Action("external", "crash"); err == nil {
		t.Fatal("unowned process control accepted")
	}
	if err = m.Action(a.ID, "crash"); err != nil {
		t.Fatal(err)
	}
	if err = m.Action(a.ID, "restart"); err != nil {
		t.Fatal(err)
	}
	if err = m.Action(b.ID, "crash"); err != nil {
		t.Fatal(err)
	}
	m.Close()
	reopened, err := OpenLocalNodes(wrapper, seed, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	peers := reopened.Peers()
	if len(peers) != 2 || peers[0] != a || peers[1] != b {
		t.Fatal("identity/ports changed on reopen")
	}
	if reopened.children[a.ID] == nil || reopened.children[b.ID] != nil {
		t.Fatal("running/stopped intent not recovered")
	}
	if !reopened.CanDelete(a.ID) || !reopened.CanDelete(b.ID) || reopened.CanDelete("external") {
		t.Fatal("unexpected CanDelete result")
	}
	// Create a dummy data dir for b to verify disk cleanup alongside running a cleanup.
	bData := filepath.Join(dir, b.ID)
	if err = os.MkdirAll(bData, 0700); err != nil {
		t.Fatal(err)
	}
	if err = reopened.Action(a.ID, "delete"); err != nil {
		t.Fatalf("delete running local node: %v", err)
	}
	if err = reopened.Action(b.ID, "delete"); err != nil {
		t.Fatalf("delete stopped local node: %v", err)
	}
	if _, statErr := os.Stat(bData); !os.IsNotExist(statErr) {
		t.Fatalf("expected deleted data dir %s removed, got %v", bData, statErr)
	}
	if _, statErr := os.Stat(filepath.Join(dir, a.ID+".log")); !os.IsNotExist(statErr) {
		t.Fatalf("expected deleted log removed, got %v", statErr)
	}
	reopened.Close()
	afterDelete, err := OpenLocalNodes(wrapper, seed, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer afterDelete.Close()
	if len(afterDelete.Peers()) != 0 {
		t.Fatalf("expected 0 peers after deleting all local nodes, got %+v", afterDelete.Peers())
	}
	// Verify configured/seed nodes cannot be deleted from disk.
	seedOnly := filepath.Join(root, "seed_only.json")
	seedPeer := raft.Peer{ID: "node1", HTTPAddress: "http://127.0.0.1:18101", GRPCAddress: "127.0.0.1:19101"}
	if err = os.WriteFile(seedOnly, []byte(`{"peers":[{"id":"node1","http_address":"http://127.0.0.1:18101","grpc_address":"127.0.0.1:19101"}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	cfgSup := &LocalNodes{
		configured: map[string]raft.Peer{"node1": seedPeer},
		seedIDs:    map[string]bool{"node1": true},
		records:    []localRecord{{Peer: seedPeer, Enabled: false}},
	}
	if cfgSup.CanDelete("node1") {
		t.Fatal("configured seed node must not be deletable")
	}
	if err = cfgSup.Action("node1", "delete"); err == nil {
		t.Fatal("expected error deleting configured seed node")
	}
}

func TestLocalProcessRequestBoundary(t *testing.T) {
	m := &LocalNodes{}
	mux := http.NewServeMux()
	m.routes(mux)
	for _, tc := range []struct {
		host, body string
		want       int
	}{
		{"evil.example:8080", `{"action":"create"}`, 403},
		{"127.0.0.1:8080", `{"action":"create"} {}`, 400},
		{"127.0.0.1:8080", `{"action":"create","command":"anything"}`, 400},
		{"127.0.0.1:8080", `{"action":"crash","id":"external"}`, 409},
		{"127.0.0.1:8080", `{"action":"delete","id":"external"}`, 409},
	} {
		r := httptest.NewRequest("POST", "/demo/api/cluster/process", strings.NewReader(tc.body))
		r.Host = tc.host
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Fatalf("%s: got %d want %d", tc.body, w.Code, tc.want)
		}
	}
}
