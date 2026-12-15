package streaming

import (
	"bytes"
	"testing"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/bsky"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/api/lextypes"
	"github.com/jcalabro/atmos/car"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/gt"
)

func buildBenchCommitEvent(b *testing.B) ([]byte, []byte, Event) {
	b.Helper()

	post := bsky.FeedPost{
		LexiconTypeID: "app.bsky.feed.post",
		CreatedAt:     "2024-01-15T12:00:00.000Z",
		Text:          "Hello from the firehose benchmark!",
		Langs:         []string{"en"},
	}
	recBytes, err := post.MarshalCBOR()
	if err != nil {
		b.Fatal(err)
	}
	recCID := cbor.ComputeCID(cbor.CodecDagCBOR, recBytes)

	var carBuf bytes.Buffer
	if err := car.WriteAll(&carBuf, []cbor.CID{recCID}, []car.Block{{CID: recCID, Data: recBytes}}); err != nil {
		b.Fatal(err)
	}

	since := "3jqfcqzm3fo2i"
	commit := comatproto.SyncSubscribeRepos_Commit{
		LexiconTypeID: "com.atproto.sync.subscribeRepos#commit",
		Blobs:         []lextypes.LexCIDLink{},
		Commit:        lextypes.LexCIDLink{Link: recCID.String()},
		Repo:          "did:plc:z72i7hdynmk6r22z27h6tvur",
		Rev:           "3jqfcqzm3fo2j",
		Since:         gt.Some(since),
		Seq:           123456789,
		Time:          "2024-01-15T12:00:00.000Z",
		Blocks:        carBuf.Bytes(),
		Ops: []comatproto.SyncSubscribeRepos_RepoOp{
			{
				Action: "create",
				Path:   "app.bsky.feed.post/" + string(atmos.NewTID(1700000000000000, 1)),
				CID:    gt.Some(lextypes.LexCIDLink{Link: recCID.String()}),
			},
		},
	}

	body, err := commit.MarshalCBOR()
	if err != nil {
		b.Fatal(err)
	}
	v0Frame := buildDecodeFrame("#commit", body)

	payloadJSON, err := commit.MarshalJSON()
	if err != nil {
		b.Fatal(err)
	}
	v1Frame := make([]byte, 0, len(payloadJSON)+32)
	v1Frame = append(v1Frame, `{"$type":"message","payload":`...)
	v1Frame = append(v1Frame, payloadJSON...)
	v1Frame = append(v1Frame, '}')

	evt, err := decodeFrame(v0Frame)
	if err != nil {
		b.Fatal(err)
	}
	return v0Frame, v1Frame, evt
}

func BenchmarkDecodeFrame_Commit(b *testing.B) {
	v0Frame, _, _ := buildBenchCommitEvent(b)
	b.ReportAllocs()
	b.SetBytes(int64(len(v0Frame)))
	b.ResetTimer()
	for b.Loop() {
		if _, err := decodeFrame(v0Frame); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeV1JSONFrame_Commit(b *testing.B) {
	_, v1Frame, _ := buildBenchCommitEvent(b)
	b.ReportAllocs()
	b.SetBytes(int64(len(v1Frame)))
	b.ResetTimer()
	for b.Loop() {
		if _, err := decodeV1JSONFrame(v1Frame); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeJetstreamFrame_Commit(b *testing.B) {
	frame := []byte(`{"did":"did:plc:eygmaihciaxprqvxpfvl6flk","time_us":1725911162329308,"kind":"commit","commit":{"rev":"3l3qo2vutsw2b","operation":"create","collection":"app.bsky.feed.like","rkey":"3l3qo2vuowo2b","record":{"$type":"app.bsky.feed.like","createdAt":"2024-09-09T19:46:02.102Z","subject":{"cid":"bafyreidwaivazkwu67xztlmuobx35hs2lnfh3kolmgfmucldvhd3sgzcqi","uri":"at://did:plc:test/app.bsky.feed.post/abc"}},"cid":"bafyreidwaivazkwu67xztlmuobx35hs2lnfh3kolmgfmucldvhd3sgzcqi"}}`)
	b.ReportAllocs()
	b.SetBytes(int64(len(frame)))
	for b.Loop() {
		if _, err := decodeJetstreamFrame(frame); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEventOperations_Commit(b *testing.B) {
	_, _, evt := buildBenchCommitEvent(b)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for op, err := range evt.Operations() {
			if err != nil {
				b.Fatal(err)
			}
			var post bsky.FeedPost
			if err := op.Decode(&post); err != nil {
				b.Fatal(err)
			}
		}
	}
}
