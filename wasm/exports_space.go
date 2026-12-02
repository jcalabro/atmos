//go:build js && wasm

package main

import (
	"encoding/hex"
	"sync"
	"syscall/js"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/oauth"
	"github.com/jcalabro/atmos/space"
)

var (
	lthashMu     sync.Mutex
	lthashNextID int
	lthashes     = make(map[int]*space.LtHash)
)

func registerSpace(atp js.Value) {
	ns := js.Global().Get("Object").New()
	ns.Set("parseScope", js.FuncOf(jsParseSpaceScope))
	ns.Set("lthashNew", js.FuncOf(jsLtHashNew))
	ns.Set("lthashAdd", js.FuncOf(jsLtHashAdd))
	ns.Set("lthashRemove", js.FuncOf(jsLtHashRemove))
	ns.Set("lthashDigest", js.FuncOf(jsLtHashDigest))
	ns.Set("lthashFree", js.FuncOf(jsLtHashFree))
	atp.Set("space", ns)
}

func jsParseSpaceScope(_ js.Value, args []js.Value) any {
	if len(args) < 1 {
		panic("space.parseScope: missing scope argument")
	}
	p, err := oauth.ParseSpacePermission(args[0].String())
	if err != nil {
		panic("space.parseScope: " + err.Error())
	}
	colls := make([]any, len(p.Collections))
	for i, c := range p.Collections {
		colls[i] = c
	}
	actions := make([]any, len(p.Actions))
	for i, a := range p.Actions {
		actions[i] = string(a)
	}
	manage := make([]any, len(p.Manage))
	for i, m := range p.Manage {
		manage[i] = string(m)
	}
	return jsObj(
		"spaceType", p.SpaceType,
		"authority", p.Authority,
		"skey", p.SKey,
		"collections", js.ValueOf(colls),
		"actions", js.ValueOf(actions),
		"manage", js.ValueOf(manage),
		"canonical", p.String(),
	)
}

func jsLtHashNew(_ js.Value, _ []js.Value) any {
	lthashMu.Lock()
	lthashNextID++
	id := lthashNextID
	lthashes[id] = space.NewLtHash()
	lthashMu.Unlock()
	return id
}

func parseLtHashEntry(fn string, args []js.Value) (int, atmos.NSID, atmos.RecordKey, string) {
	if len(args) < 4 {
		panic(fn + ": expected (handle, collection, rkey, cid)")
	}
	coll, err := atmos.ParseNSID(args[1].String())
	if err != nil {
		panic(fn + ": invalid collection: " + err.Error())
	}
	rkey, err := atmos.ParseRecordKey(args[2].String())
	if err != nil {
		panic(fn + ": invalid rkey: " + err.Error())
	}
	cidStr := args[3].String()
	if _, err := cbor.ParseCIDString(cidStr); err != nil {
		panic(fn + ": invalid cid: " + err.Error())
	}
	return args[0].Int(), coll, rkey, cidStr
}

func jsLtHashAdd(_ js.Value, args []js.Value) any {
	id, coll, rkey, cidStr := parseLtHashEntry("space.lthashAdd", args)
	lthashMu.Lock()
	h, ok := lthashes[id]
	lthashMu.Unlock()
	if !ok {
		panic("space.lthashAdd: invalid lthash handle")
	}
	h.Add(coll, rkey, cidStr)
	return nil
}

func jsLtHashRemove(_ js.Value, args []js.Value) any {
	id, coll, rkey, cidStr := parseLtHashEntry("space.lthashRemove", args)
	lthashMu.Lock()
	h, ok := lthashes[id]
	lthashMu.Unlock()
	if !ok {
		panic("space.lthashRemove: invalid lthash handle")
	}
	h.Remove(coll, rkey, cidStr)
	return nil
}

func jsLtHashDigest(_ js.Value, args []js.Value) any {
	if len(args) < 1 {
		panic("space.lthashDigest: missing handle argument")
	}
	id := args[0].Int()
	lthashMu.Lock()
	h, ok := lthashes[id]
	lthashMu.Unlock()
	if !ok {
		panic("space.lthashDigest: invalid lthash handle")
	}
	d := h.Digest()
	return hex.EncodeToString(d[:])
}

func jsLtHashFree(_ js.Value, args []js.Value) any {
	if len(args) < 1 {
		panic("space.lthashFree: missing handle argument")
	}
	id := args[0].Int()
	lthashMu.Lock()
	delete(lthashes, id)
	lthashMu.Unlock()
	return nil
}
