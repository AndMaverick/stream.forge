package wire

import (
	"bufio"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"

	"streamforge/internal/codec"
)

// Connection kinds.
const (
	KindClient uint8 = 0
	KindPeer   uint8 = 1
)

const (
	magic   = "SFG1"
	version = 1
)

// Op is an operation that access control lists grant.
type Op uint8

const (
	OpProduce Op = iota + 1 // append to a topic
	OpConsume               // fetch and list offsets of a topic
	OpGroup                 // join, heartbeat, leave, commit, fetch offsets of a consumer group
	OpAdmin                 // create topics, reassign partitions, status
)

var opNames = map[string]Op{"produce": OpProduce, "consume": OpConsume, "group": OpGroup, "admin": OpAdmin}

// Rule grants operations on resources. Patterns are exact names or a prefix
// followed by "*"; "*" alone matches everything.
type Rule struct {
	Allow     []string `json:"allow"`
	Resources []string `json:"resources"`
}

// User is a credential with its access rules.
type User struct {
	Name   string `json:"name"`
	Secret string `json:"secret"` // hex or plain text, used as the HMAC key
	Admin  bool   `json:"admin"`  // all operations on all resources
	Rules  []Rule `json:"rules"`
}

// Auth is the authentication and authorisation configuration.
type Auth struct {
	// ClusterKey authenticates broker to broker connections.
	ClusterKey string `json:"cluster_key"`
	Users      []User `json:"users"`

	byName map[string]*User
}

// LoadAuth reads and validates an authentication file.
func LoadAuth(path string) (*Auth, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var a Auth
	if err := json.Unmarshal(raw, &a); err != nil {
		return nil, fmt.Errorf("auth file %s: %w", path, err)
	}
	if err := a.Init(); err != nil {
		return nil, fmt.Errorf("auth file %s: %w", path, err)
	}
	return &a, nil
}

// Init validates the configuration and builds the lookup tables.
func (a *Auth) Init() error {
	if len(a.ClusterKey) < 16 {
		return errors.New("cluster_key must be at least 16 characters")
	}
	a.byName = map[string]*User{}
	for i := range a.Users {
		u := &a.Users[i]
		if u.Name == "" || len(u.Secret) < 8 {
			return fmt.Errorf("user %q: name is required and secret needs at least 8 characters", u.Name)
		}
		if _, dup := a.byName[u.Name]; dup {
			return fmt.Errorf("duplicate user %q", u.Name)
		}
		for _, r := range u.Rules {
			for _, op := range r.Allow {
				if _, ok := opNames[op]; !ok {
					return fmt.Errorf("user %q: unknown operation %q", u.Name, op)
				}
			}
		}
		a.byName[u.Name] = u
	}
	return nil
}

func match(pattern, name string) bool {
	if pattern == "*" {
		return true
	}
	if strings.HasSuffix(pattern, "*") {
		return strings.HasPrefix(name, pattern[:len(pattern)-1])
	}
	return pattern == name
}

// Allowed reports whether the named user may perform op on resource (a topic
// name, or a group name for OpGroup). Unknown users are never allowed. A nil Auth
// allows everything (anonymous mode, which the server only enables explicitly).
func (a *Auth) Allowed(user string, op Op, resource string) bool {
	if a == nil {
		return true
	}
	u := a.byName[user]
	if u == nil {
		return false
	}
	if u.Admin {
		return true
	}
	for _, r := range u.Rules {
		granted := false
		for _, o := range r.Allow {
			if opNames[o] == op {
				granted = true
			}
		}
		if !granted {
			continue
		}
		for _, p := range r.Resources {
			if match(p, resource) {
				return true
			}
		}
	}
	return false
}

func mac(key []byte, parts ...[]byte) []byte {
	m := hmac.New(sha256.New, key)
	for _, p := range parts {
		var l [4]byte
		l[0], l[1], l[2], l[3] = byte(len(p)>>24), byte(len(p)>>16), byte(len(p)>>8), byte(len(p))
		m.Write(l[:])
		m.Write(p)
	}
	return m.Sum(nil)
}

func keyBytes(s string) []byte {
	if b, err := hex.DecodeString(s); err == nil && len(b) >= 16 {
		return b
	}
	return []byte(s)
}

// Session is the outcome of a successful handshake.
type Session struct {
	Kind   uint8
	User   string // authenticated user, "" for anonymous
	PeerID int32  // sender broker id for peer connections
}

// ErrAuth is returned when the handshake fails.
var ErrAuth = errors.New("wire: authentication failed")

// ServerHandshake runs the server side of the handshake on conn. With a nil
// auth the connection is admitted anonymously (client kind only). The deadline
// bounds the whole exchange.
func ServerHandshake(conn net.Conn, br *bufio.Reader, auth *Auth, nodeID int32, timeout time.Duration) (Session, error) {
	conn.SetDeadline(time.Now().Add(timeout))
	defer conn.SetDeadline(time.Time{})
	nonce := make([]byte, 32)
	if _, err := rand.Read(nonce); err != nil {
		return Session{}, err
	}
	w := codec.Writer{}
	w.Buf = append(w.Buf, magic...)
	w.U8(version)
	w.I32(nodeID)
	w.Bool(auth != nil)
	w.Bytes(nonce)
	if err := WriteFrame(conn, w.Buf); err != nil {
		return Session{}, err
	}
	frame, err := ReadFrame(br, 4096)
	if err != nil {
		return Session{}, err
	}
	r := codec.NewReader(frame)
	kind := r.U8()
	user := r.Str()
	peerID := r.I32()
	clientNonce := r.Bytes()
	clientMAC := r.Bytes()
	if r.Done() != nil || (kind != KindClient && kind != KindPeer) {
		reply(conn, false, nil)
		return Session{}, fmt.Errorf("%w: malformed hello", ErrAuth)
	}
	s := Session{Kind: kind, User: user, PeerID: peerID}
	if auth == nil {
		if kind == KindPeer {
			reply(conn, false, nil)
			return Session{}, fmt.Errorf("%w: peer connections need a cluster key", ErrAuth)
		}
		reply(conn, true, nil)
		return s, nil
	}
	var key []byte
	if kind == KindPeer {
		key = keyBytes(auth.ClusterKey)
		s.User = ""
	} else {
		u := auth.byName[user]
		if u == nil {
			// Do the same work as for a known user so timing does not reveal names.
			mac(keyBytes("00000000000000000000000000000000"), []byte{kind}, []byte(user), nonce)
			reply(conn, false, nil)
			return Session{}, fmt.Errorf("%w: unknown user", ErrAuth)
		}
		key = keyBytes(u.Secret)
	}
	var id [4]byte
	id[0], id[1], id[2], id[3] = byte(uint32(peerID)>>24), byte(uint32(peerID)>>16), byte(uint32(peerID)>>8), byte(uint32(peerID))
	want := mac(key, []byte("sf-client-v1"), []byte{kind}, []byte(user), id[:], nonce, clientNonce)
	if !hmac.Equal(want, clientMAC) {
		reply(conn, false, nil)
		return Session{}, fmt.Errorf("%w: bad credentials", ErrAuth)
	}
	proof := mac(key, []byte("sf-server-v1"), nonce, clientNonce)
	reply(conn, true, proof)
	return s, nil
}

func reply(conn net.Conn, ok bool, proof []byte) {
	w := codec.Writer{}
	w.Bool(ok)
	w.Bytes(proof)
	WriteFrame(conn, w.Buf)
}

// ClientHandshake authenticates as user (kind KindClient) or as broker peerID
// (KindPeer, with secret set to the cluster key). With an empty secret it
// connects anonymously. It verifies the server's proof, so a client with a
// secret only talks to a server that knows it.
func ClientHandshake(conn net.Conn, br *bufio.Reader, kind uint8, user, secret string, peerID int32, timeout time.Duration) (serverID int32, err error) {
	conn.SetDeadline(time.Now().Add(timeout))
	defer conn.SetDeadline(time.Time{})
	frame, err := ReadFrame(br, 4096)
	if err != nil {
		return 0, err
	}
	r := codec.NewReader(frame)
	if string(r.BytesNoCopyN(len(magic))) != magic || r.U8() != version {
		return 0, fmt.Errorf("wire: not a stream.forge server or unsupported version")
	}
	serverID = r.I32()
	authRequired := r.Bool()
	nonce := r.Bytes()
	if r.Done() != nil {
		return 0, errors.New("wire: malformed server hello")
	}
	if authRequired && secret == "" {
		return serverID, fmt.Errorf("%w: server requires credentials", ErrAuth)
	}
	clientNonce := make([]byte, 32)
	if _, err := rand.Read(clientNonce); err != nil {
		return 0, err
	}
	var id [4]byte
	id[0], id[1], id[2], id[3] = byte(uint32(peerID)>>24), byte(uint32(peerID)>>16), byte(uint32(peerID)>>8), byte(uint32(peerID))
	key := keyBytes(secret)
	var m []byte
	if secret != "" {
		m = mac(key, []byte("sf-client-v1"), []byte{kind}, []byte(user), id[:], nonce, clientNonce)
	}
	w := codec.Writer{}
	w.U8(kind)
	w.Str(user)
	w.I32(peerID)
	w.Bytes(clientNonce)
	w.Bytes(m)
	if err := WriteFrame(conn, w.Buf); err != nil {
		return serverID, err
	}
	frame, err = ReadFrame(br, 4096)
	if err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return serverID, err
	}
	rr := codec.NewReader(frame)
	ok := rr.Bool()
	proof := rr.Bytes()
	if rr.Done() != nil {
		return serverID, errors.New("wire: malformed handshake reply")
	}
	if !ok {
		return serverID, ErrAuth
	}
	if authRequired {
		if !hmac.Equal(proof, mac(key, []byte("sf-server-v1"), nonce, clientNonce)) {
			return serverID, fmt.Errorf("%w: server failed to prove it knows the secret", ErrAuth)
		}
	}
	return serverID, nil
}
