// Copyright 2026 Boeger IT Sh.p.k
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package hoarddb_test

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/primitive"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/hoarddbwire/trust"
	"github.com/hoarddb/hoarddb-go/internal/servertest"
	"github.com/hoarddb/hoarddb-go/ring"
)

// manyLedger creates app.Ledger, a bucket whose documents carry one store of each type a many verb works on,
// and a document of the given ids. A bucket of its own keeps the many steps from changing what the steps of
// TestRingEveryMethodAgainstAServer count.
func manyLedger(t *testing.T, scene *ringScene, ids ...string) *ring.Bucket {
	t.Helper()
	if _, err := scene.client.CreateBucket(scene.ctx, "app", "Ledger", []ring.FieldDecl{{Name: "Name", Type: "string"},
		{Name: "Entries", Type: "fifoStore"}, {Name: "Stack", Type: "lifoStore"}, {Name: "Friends", Type: "hashStore"},
		{Name: "Tree", Type: "btreeStore"}, {Name: "Jobs", Type: "heapStore"}}); err != nil {
		t.Fatalf("CreateBucket app.Ledger: %v", err)
	}
	ledger := scene.client.Bucket("app", "Ledger")
	for _, id := range ids {
		ringApplied(t, "insert "+id)(ledger.Insert(scene.ctx, id, ring.Doc{"Name": id}))
	}
	return ledger
}

func manyLabels(labels ...string) []any {
	elements := make([]any, len(labels))
	for i, label := range labels {
		elements[i] = ringLabelled(label)
	}
	return elements
}

// manyRefusedOnARelease asserts a v1.1.x server refuses a many verb as a verb it does not know: INVALID_ARGUMENT
// naming the verb number. Nothing is written, so the document's stores stay empty.
func manyRefusedOnARelease(t *testing.T, what string, verb byte, err error) {
	t.Helper()
	refusal := ringRefusal(t, what, err)
	if refusal.Code != ringwire.CodeInvalidArgument || !strings.Contains(refusal.Message, fmt.Sprintf("store verb %d", verb)) {
		t.Fatalf("%s on a released server: %v; want INVALID_ARGUMENT naming store verb %d", what, refusal, verb)
	}
}

// stepPushManyOnARelease, stepPushHeapManyOnARelease and stepPutManyOnARelease are the steps' release forms: the
// Ledger bucket is made as the next form makes it, and each call is refused by the server for its verb number.
func stepPushManyOnARelease(t *testing.T, scene *ringScene) {
	ledger := manyLedger(t, scene, "l1", "l2")
	_, err := ledger.PushMany(scene.ctx, "l1", "Entries", manyLabels("coffee"))
	manyRefusedOnARelease(t, "PushMany", ringwire.VerbPushMany, err)
}

func stepPushHeapManyOnARelease(t *testing.T, scene *ringScene) {
	_, err := scene.client.Bucket("app", "Ledger").PushHeapMany(scene.ctx, "l1", "Jobs", []ring.HeapEntry{{EntryID: "a", Priority: 1, Element: ringLabelled("a")}})
	manyRefusedOnARelease(t, "PushHeapMany", ringwire.VerbPushMany, err)
}

func stepPutManyOnARelease(t *testing.T, scene *ringScene) {
	_, err := scene.client.Bucket("app", "Ledger").PutMany(scene.ctx, "l1", "Friends", []ring.KeyedEntry{{Key: "k", Element: ringLabelled("v")}})
	manyRefusedOnARelease(t, "PutMany", ringwire.VerbPutMany, err)
}

// The Store steps' release forms: each calls its own method and asserts the refusal of its verb.
func stepStorePushManyOnARelease(t *testing.T, scene *ringScene) {
	_, err := scene.client.Bucket("app", "Ledger").Entity("l2").Store("Entries").PushMany(scene.ctx, manyLabels("one"))
	manyRefusedOnARelease(t, "Store.PushMany", ringwire.VerbPushMany, err)
}

func stepStorePushHeapManyOnARelease(t *testing.T, scene *ringScene) {
	_, err := scene.client.Bucket("app", "Ledger").Entity("l2").Store("Jobs").PushHeapMany(scene.ctx, []ring.HeapEntry{{EntryID: "j", Priority: 2, Element: ringLabelled("j")}})
	manyRefusedOnARelease(t, "Store.PushHeapMany", ringwire.VerbPushMany, err)
}

func stepStorePutManyOnARelease(t *testing.T, scene *ringScene) {
	_, err := scene.client.Bucket("app", "Ledger").Field("l2", "Friends").PutMany(scene.ctx, []ring.KeyedEntry{{Key: "k", Element: ringLabelled("v")}})
	manyRefusedOnARelease(t, "Store.PutMany", ringwire.VerbPutMany, err)
}

// Store.PushHeap is a push to a heapStore (verb 1), which a v1.1.x server takes, so its release form is the next form.
func stepStorePushHeapOnARelease(t *testing.T, scene *ringScene) { stepStorePushHeap(t, scene) }

func stepStorePushHeap(t *testing.T, scene *ringScene) {
	ledger := scene.client.Bucket("app", "Job")
	ringApplied(t, "Store.PushHeap")(ledger.Entity("q1").Store("Queue").PushHeap(scene.ctx, "mid", 5, ringLabelled("mid")))
	if count, err := ledger.StoreCount(scene.ctx, "q1", "Queue"); err != nil || count != 2 {
		t.Fatalf("StoreCount of the heap after Store.PushHeap: %d, %v; want 2 (the Bucket.PushHeap step left one)", count, err)
	}
}

// stepPushMany appends three elements to a fifoStore and three to a lifoStore in one call each, reads them back in
// list order, sees the lifoStore pop the last one first, and sees the client refuse the call on a heapStore.
func stepPushMany(t *testing.T, scene *ringScene) {
	ledger := manyLedger(t, scene, "l1", "l2")
	ringApplied(t, "push many to the fifoStore")(ledger.PushMany(scene.ctx, "l1", "Entries", manyLabels("coffee", "tea", "milk")))
	page, err := ledger.StoreList(scene.ctx, "l1", "Entries", 10, nil)
	if err != nil || ringLabels(page.Elements) != "coffee,tea,milk" {
		t.Fatalf("StoreList after push many: %q, %v; want coffee,tea,milk in list order", ringLabels(page.Elements), err)
	}
	ringApplied(t, "push many to the lifoStore")(ledger.PushMany(scene.ctx, "l1", "Stack", manyLabels("a", "b", "c")))
	top, err := ledger.Pop(scene.ctx, "l1", "Stack")
	if err != nil || ringLabels([]bson.Raw{top}) != "c" {
		t.Fatalf("Pop of the lifoStore after push many a,b,c: %v, %v; want the last element, c", top, err)
	}
	if _, err := ledger.PushMany(scene.ctx, "l1", "Jobs", manyLabels("x")); err == nil || !strings.Contains(err.Error(), "PushHeapMany") {
		t.Fatalf("PushMany on a heapStore: %v; want the client's refusal naming PushHeapMany", err)
	}
}

// stepPushHeapMany adds three entries to a heapStore in one call and pops them highest priority first.
func stepPushHeapMany(t *testing.T, scene *ringScene) {
	ledger := scene.client.Bucket("app", "Ledger")
	ringApplied(t, "push heap many")(ledger.PushHeapMany(scene.ctx, "l1", "Jobs", []ring.HeapEntry{
		{EntryID: "low", Priority: 1, Element: ringLabelled("low")}, {EntryID: "high", Priority: 9, Element: ringLabelled("high")},
		{EntryID: "mid", Priority: 5, Element: ringLabelled("mid")}}))
	if count, err := ledger.StoreCount(scene.ctx, "l1", "Jobs"); err != nil || count != 3 {
		t.Fatalf("StoreCount of the heap after push heap many: %d, %v; want 3", count, err)
	}
	for _, want := range []string{"high", "mid", "low"} {
		got, err := ledger.Pop(scene.ctx, "l1", "Jobs")
		if err != nil || ringLabels([]bson.Raw{got}) != want {
			t.Fatalf("Pop of the heap: %v, %v; want %s", got, err, want)
		}
	}
	if _, err := ledger.PushHeapMany(scene.ctx, "l1", "Entries", []ring.HeapEntry{{EntryID: "x", Priority: 1, Element: ringLabelled("x")}}); err == nil || !strings.Contains(err.Error(), "use PushMany") {
		t.Fatalf("PushHeapMany on a fifoStore: %v; want the client's refusal naming PushMany", err)
	}
}

// stepPutMany stores three keys in a hashStore and in a btreeStore, replaces one key and adds one in a second
// call, and reads the count and an element back.
func stepPutMany(t *testing.T, scene *ringScene) {
	ledger := scene.client.Bucket("app", "Ledger")
	friends := func(since int, names ...string) []ring.KeyedEntry {
		entries := make([]ring.KeyedEntry, len(names))
		for i, name := range names {
			entries[i] = ring.KeyedEntry{Key: name, Element: bson.D{{Key: "since", Value: int32(since)}}}
		}
		return entries
	}
	for _, field := range []string{"Friends", "Tree"} {
		ringApplied(t, "put many into "+field)(ledger.PutMany(scene.ctx, "l1", field, friends(2020, "grace", "alan", "linus")))
		if count, err := ledger.StoreCount(scene.ctx, "l1", field); err != nil || count != 3 {
			t.Fatalf("StoreCount of %s after put many: %d, %v; want 3", field, count, err)
		}
		ringApplied(t, "put many again into "+field)(ledger.PutMany(scene.ctx, "l1", field, friends(2024, "grace", "ada")))
		if count, err := ledger.StoreCount(scene.ctx, "l1", field); err != nil || count != 4 {
			t.Fatalf("StoreCount of %s after a put many that replaced one key and added one: %d, %v; want 4 (the replaced key is not counted twice)", field, count, err)
		}
		got, err := ledger.StoreGet(scene.ctx, "l1", field, "grace")
		if err != nil || ringWhole(t, got, "since") != 2024 {
			t.Fatalf("StoreGet of grace after the second put many: %v, %v; want since 2024", got, err)
		}
	}
	if _, err := ledger.PutMany(scene.ctx, "l1", "Entries", friends(1, "x")); err == nil || !strings.Contains(err.Error(), "use PushMany") {
		t.Fatalf("PutMany on a fifoStore: %v; want the client's refusal naming PushMany", err)
	}
}

// stepStorePushMany, stepStorePushHeapMany and stepStorePutMany send the three calls through the Store handle of
// document l2, then count what the handle wrote.
func stepStorePushMany(t *testing.T, scene *ringScene) {
	ledger := scene.client.Bucket("app", "Ledger")
	ringApplied(t, "Store.PushMany")(ledger.Entity("l2").Store("Entries").PushMany(scene.ctx, manyLabels("one", "two")))
	if count, err := ledger.StoreCount(scene.ctx, "l2", "Entries"); err != nil || count != 2 {
		t.Fatalf("StoreCount of Entries after Store.PushMany: %d, %v; want 2", count, err)
	}
}

func stepStorePushHeapMany(t *testing.T, scene *ringScene) {
	ledger := scene.client.Bucket("app", "Ledger")
	ringApplied(t, "Store.PushHeapMany")(ledger.Entity("l2").Store("Jobs").PushHeapMany(scene.ctx, []ring.HeapEntry{{EntryID: "j", Priority: 2, Element: ringLabelled("j")}}))
	if count, err := ledger.StoreCount(scene.ctx, "l2", "Jobs"); err != nil || count != 1 {
		t.Fatalf("StoreCount of Jobs after Store.PushHeapMany: %d, %v; want 1", count, err)
	}
}

func stepStorePutMany(t *testing.T, scene *ringScene) {
	ledger := scene.client.Bucket("app", "Ledger")
	ringApplied(t, "Store.PutMany")(ledger.Field("l2", "Friends").PutMany(scene.ctx, []ring.KeyedEntry{{Key: "k", Element: ringLabelled("v")}}))
	if count, err := ledger.StoreCount(scene.ctx, "l2", "Friends"); err != nil || count != 1 {
		t.Fatalf("StoreCount of Friends after Store.PutMany: %d, %v; want 1", count, err)
	}
}

// TestManyVerbsAllOrNothingAndBoundsAgainstAServer runs push many and put many against a server built from next
// (the server side of these verbs): 1,000 keys written by one call and read back by one StoreList; a call the owner refuses (a key
// named twice) leaves the store as it was, the keys before the repeat included; 1,001 elements refused by the client
// before it sends; and the same 1,001 elements sent by hand, which the server's edge refuses in R1's words.
func TestManyVerbsAllOrNothingAndBoundsAgainstAServer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	scene := &ringScene{ctx: ctx, server: servertest.Start(t, servertest.Options{})}
	client, err := ring.Dial(ctx, ring.Options{Addr: scene.server.Address, User: scene.server.User, Password: scene.server.Password, Fingerprint: scene.server.Fingerprint})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	scene.client = client
	if _, err := client.CreateDatabase(ctx, "app", 0); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("HOARDDB_SERVER_RELEASE") != "" {
		ledger := manyLedger(t, scene, "big")
		_, err := ledger.PutMany(ctx, "big", "Friends", []ring.KeyedEntry{{Key: "k", Element: ringLabelled("v")}})
		manyRefusedOnARelease(t, "PutMany", ringwire.VerbPutMany, err)
		return
	}
	ledger := manyLedger(t, scene, "big", "twice")

	// 1,000 elements in one call, read back in one page.
	keyed := make([]ring.KeyedEntry, ringwire.MaxManyElements)
	for i := range keyed {
		keyed[i] = ring.KeyedEntry{Key: fmt.Sprintf("k%04d", i), Element: bson.D{{Key: "n", Value: int32(i)}}}
	}
	ringApplied(t, "put many of 1000")(ledger.PutMany(ctx, "big", "Friends", keyed))
	page, err := ledger.StoreList(ctx, "big", "Friends", 1000, nil)
	if err != nil || len(page.Elements) != 1000 || page.More {
		t.Fatalf("StoreList after a put many of 1000: %d elements, more %v, %v; want all 1000 in one page", len(page.Elements), page.More, err)
	}
	if got, err := ledger.StoreCount(ctx, "big", "Friends"); err != nil || got != 1000 {
		t.Fatalf("StoreCount after a put many of 1000: %d, %v", got, err)
	}

	// The owner refuses a key named twice, and nothing of the call is stored: neither the keys before the repeat nor
	// the one after it, and the count does not move.
	ringApplied(t, "seed one key")(ledger.PutMany(ctx, "twice", "Friends", []ring.KeyedEntry{{Key: "seed", Element: ringLabelled("seed")}}))
	grace := ringLabelled("grace")
	_, err = ledger.PutMany(ctx, "twice", "Friends", []ring.KeyedEntry{{Key: "grace", Element: grace}, {Key: "alan", Element: grace}, {Key: "grace", Element: grace}, {Key: "linus", Element: grace}})
	refusal := ringRefusal(t, "a put many that names grace twice", err)
	if refusal.Code != ringwire.CodeInvalidArgument || !strings.Contains(refusal.Message, `elements 0 and 2 both name key "grace"`) ||
		!strings.Contains(refusal.Message, "Nothing was written") {
		t.Fatalf("the repeated key was refused with %v; want INVALID_ARGUMENT naming elements 0 and 2 and saying nothing was written", refusal)
	}
	if count, err := ledger.StoreCount(ctx, "twice", "Friends"); err != nil || count != 1 {
		t.Fatalf("StoreCount after the refused put many: %d, %v; want 1, the seed alone", count, err)
	}
	for _, key := range []string{"grace", "alan", "linus"} {
		if _, err := ledger.StoreGet(ctx, "twice", "Friends", key); err == nil {
			t.Fatalf("%s is stored although the put many that named it was refused", key)
		}
	}
	// The same refusal for a push many on a heapStore: the pair (priority, entry id) named twice.
	_, err = ledger.PushHeapMany(ctx, "twice", "Jobs", []ring.HeapEntry{{EntryID: "a", Priority: 1, Element: grace}, {EntryID: "b", Priority: 2, Element: grace}, {EntryID: "a", Priority: 1, Element: grace}})
	refusal = ringRefusal(t, "a push heap many that names (1, a) twice", err)
	if refusal.Code != ringwire.CodeInvalidArgument || !strings.Contains(refusal.Message, `elements 0 and 2 both name entry "a" at priority 1`) {
		t.Fatalf("the repeated entry was refused with %v", refusal)
	}
	if count, err := ledger.StoreCount(ctx, "twice", "Jobs"); err != nil || count != 0 {
		t.Fatalf("StoreCount of the heap after the refused push heap many: %d, %v; want 0", count, err)
	}

	// 1,001 elements: the client refuses before it sends.
	over := make([]any, ringwire.MaxManyElements+1)
	for i := range over {
		over[i] = ringLabelled("x")
	}
	if _, err := ledger.PushMany(ctx, "twice", "Entries", over); err == nil || !strings.Contains(err.Error(), "push many takes 1 to 1000 elements and an arg of at most 1048576 bytes in one call, and this one has 1001 elements") {
		t.Fatalf("PushMany of 1001 elements: %v; want the client's R1 refusal", err)
	}
	// The same 1,001 elements sent by hand, past the client's check: the server's edge refuses them in the same words.
	edge := manySendRaw(t, scene, ledger, "twice", "Entries", over)
	if !strings.Contains(edge, "push many takes 1 to 1000 elements and an arg of at most 1048576 bytes in one call, and this one has 1001 elements") ||
		!strings.Contains(edge, "Nothing was written") {
		t.Fatalf("the server answered 1001 elements with %q; want R1", edge)
	}
	if count, err := ledger.StoreCount(ctx, "twice", "Entries"); err != nil || count != 0 {
		t.Fatalf("StoreCount of Entries after both refusals: %d, %v; want 0", count, err)
	}
}

// manySendRaw logs in on a connection of its own and sends one RING_KEYED push many of elements to field of id,
// written without the client's count check, and returns the message of the error the server answers with.
func manySendRaw(t *testing.T, scene *ringScene, ledger *ring.Bucket, id, field string, elements []any) string {
	t.Helper()
	info, err := ledger.Info(scene.ctx)
	if err != nil {
		t.Fatal(err)
	}
	var fieldID uint16
	for _, declared := range info.Fields {
		if declared.Name == field {
			fieldID = declared.ID
		}
	}
	items := make(primitive.A, len(elements))
	for i, element := range elements {
		raw, err := bson.Marshal(element)
		if err != nil {
			t.Fatal(err)
		}
		items[i] = primitive.Binary{Data: raw}
	}
	arg, err := bson.Marshal(bson.D{{Key: "vs", Value: items}})
	if err != nil {
		t.Fatal(err)
	}
	encID, err := hoarddbwire.EncodeStringID(id)
	if err != nil {
		t.Fatal(err)
	}
	body, err := ringwire.EncodeClientOp(ringwire.Op{BucketID: info.ID, DeclVersion: info.DeclVersion, SchemaVersionSeen: info.SchemaVersionSeen,
		Class: ringwire.OpStoreVerb, EncID: encID, Fields: []ringwire.FieldOp{{FieldID: fieldID, Verb: ringwire.VerbPushMany, Value: arg}}})
	if err != nil {
		t.Fatal(err)
	}
	payload := binary.BigEndian.AppendUint64(nil, 0)
	payload = binary.BigEndian.AppendUint64(payload, 0)
	payload = binary.BigEndian.AppendUint32(payload, 0)
	payload = append(payload, body...)

	config, err := trust.NewTLSConfig(scene.server.Address, trust.Policy{Pin: scene.server.Fingerprint})
	if err != nil {
		t.Fatal(err)
	}
	dialer := &tls.Dialer{NetDialer: &net.Dialer{Timeout: 10 * time.Second}, Config: config}
	conn, err := dialer.DialContext(scene.ctx, "tcp", scene.server.Address)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(20 * time.Second)); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	login, err := bson.Marshal(bson.D{{Key: "username", Value: scene.server.User}, {Key: "password", Value: scene.server.Password},
		{Key: "protocol_version", Value: uint32(1)}, {Key: "capabilities", Value: bson.A{}}, {Key: "client", Value: "many-test"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		frame hoarddbwire.Frame
		want  hoarddbwire.Opcode
	}{{hoarddbwire.Frame{Op: hoarddbwire.OpAuth, Payload: login}, hoarddbwire.OpAuthOK}, {hoarddbwire.Frame{Op: hoarddbwire.OpRingKeyed, Payload: payload}, hoarddbwire.OpError}} {
		step.frame.ID, err = hoarddbwire.NewRequestID()
		if err != nil {
			t.Fatal(err)
		}
		if err := hoarddbwire.WriteFrame(conn, step.frame); err != nil {
			t.Fatal(err)
		}
		reply, err := hoarddbwire.ReadFrame(reader)
		if err != nil || reply.Op != step.want {
			t.Fatalf("%s was answered with %v, %v; want %s", step.frame.Op, reply.Op, err, step.want)
		}
		if reply.Op == hoarddbwire.OpError {
			refusal, err := ringwire.DecodeRingError(reply.Payload)
			if err != nil || refusal.Code != ringwire.CodeInvalidArgument {
				t.Fatalf("the error frame is %+v, %v; want INVALID_ARGUMENT", refusal, err)
			}
			return refusal.Message
		}
	}
	return ""
}

// TestManyVerbsRetryAndResendAgainstAServer shows what the retry advice of PushMany, PushHeapMany and PutMany rests
// on: a retry under the same request id is answered from the server's record (deduped, the same position, nothing
// written twice) and the same id with another list is refused; a resend under a fresh request id appends again
// for PushMany (3 elements become 6) and overwrites the same pairs for PushHeapMany (the count does not grow).
func TestManyVerbsRetryAndResendAgainstAServer(t *testing.T) {
	if os.Getenv("HOARDDB_SERVER_RELEASE") != "" {
		t.Skip("a server before v1.2 does not know push many and put many")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	scene := &ringScene{ctx: ctx, server: servertest.Start(t, servertest.Options{})}
	client, err := ring.Dial(ctx, ring.Options{Addr: scene.server.Address, User: scene.server.User, Password: scene.server.Password, Fingerprint: scene.server.Fingerprint})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	scene.client = client
	if _, err := client.CreateDatabase(ctx, "app", 0); err != nil {
		t.Fatal(err)
	}
	ledger := manyLedger(t, scene, "l1")
	count := func(field string) int64 {
		t.Helper()
		got, err := ledger.StoreCount(ctx, "l1", field)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	// The same request id, the same list: deduped at the same position, the count unmoved.
	id := client.NextRequestID()
	friends := []ring.KeyedEntry{{Key: "grace", Element: ringLabelled("g")}, {Key: "alan", Element: ringLabelled("a")}, {Key: "linus", Element: ringLabelled("l")}}
	first, err := ledger.PutMany(ctx, "l1", "Friends", friends, ring.WithRequestID(id))
	if err != nil || !first.Applied() || first.Deduped || first.Position == "" {
		t.Fatalf("the first put many: %+v, %v", first, err)
	}
	again, err := ledger.PutMany(ctx, "l1", "Friends", friends, ring.WithRequestID(id))
	if err != nil || !again.Deduped || again.Position != first.Position {
		t.Fatalf("the retry under the same request id: %+v, %v; want deduped at position %s", again, err, first.Position)
	}
	if got := count("Friends"); got != 3 {
		t.Fatalf("the count after the retry is %d, want 3", got)
	}
	// The same id with another list is refused.
	_, err = ledger.PutMany(ctx, "l1", "Friends", friends[:2], ring.WithRequestID(id))
	refusal := ringRefusal(t, "the same request id with another list", err)
	if !strings.Contains(refusal.Message, "already named a different operation") {
		t.Fatalf("the same id with another list was refused with %q; want the request-id-reused text", refusal.Message)
	}
	if got := count("Friends"); got != 3 {
		t.Fatalf("the count after the refused call is %d, want 3", got)
	}

	// A fresh request id: push many appends again.
	elements := manyLabels("coffee", "tea", "milk")
	for want := int64(3); want <= 6; want += 3 {
		ringApplied(t, "push many")(ledger.PushMany(ctx, "l1", "Entries", elements))
		if got := count("Entries"); got != want {
			t.Fatalf("the count after %d push many calls is %d, want %d", want/3, got, want)
		}
	}
	// A fresh request id: push heap many overwrites the same (priority, entry id) pairs.
	entries := []ring.HeapEntry{{EntryID: "low", Priority: 1, Element: ringLabelled("low")}, {EntryID: "high", Priority: 9, Element: ringLabelled("high")}}
	for call := 1; call <= 2; call++ {
		ringApplied(t, "push heap many")(ledger.PushHeapMany(ctx, "l1", "Jobs", entries))
		if got := count("Jobs"); got != 2 {
			t.Fatalf("the count after %d push heap many calls is %d, want 2: the same pairs overwrite", call, got)
		}
	}
	// What a resend brings back: an entry popped in between returns.
	if _, err := ledger.Pop(ctx, "l1", "Jobs"); err != nil {
		t.Fatal(err)
	}
	if got := count("Jobs"); got != 1 {
		t.Fatalf("the count after a pop is %d, want 1", got)
	}
	ringApplied(t, "push heap many resent")(ledger.PushHeapMany(ctx, "l1", "Jobs", entries))
	if got := count("Jobs"); got != 2 {
		t.Fatalf("the count after the resend is %d, want 2: the popped entry came back", got)
	}
}
