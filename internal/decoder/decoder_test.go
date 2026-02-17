package decoder

import (
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

func TestNewABIDecoder(t *testing.T) {
	dec, err := NewABIDecoder(ERC20TransferABI)
	if err != nil {
		t.Fatalf("NewABIDecoder: %v", err)
	}
	if dec == nil {
		t.Fatal("decoder is nil")
	}
}

func TestABIDecoder_Decode_Transfer(t *testing.T) {
	dec, err := NewABIDecoder(ERC20TransferABI)
	if err != nil {
		t.Fatalf("NewABIDecoder: %v", err)
	}
	// Transfer(address,address,uint256) - topic0 + 2 indexed = 3 topics
	// topic0 = keccak256("Transfer(address,address,uint256)")
	log := types.Log{
		Address:     common.HexToAddress("0xdAC17F958D2ee523a2206206994597C13D831ec7"),
		Topics:      []common.Hash{
			common.HexToHash("0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"),
			common.HexToHash("0x0000000000000000000000001111111111111111111111111111111111111111"),
			common.HexToHash("0x0000000000000000000000002222222222222222222222222222222222222222"),
		},
		Data:        common.Hex2Bytes("0000000000000000000000000000000000000000000000000000000005f5e100"), // 100e6
		BlockNumber: 19000000,
		TxHash:      common.HexToHash("0xabc"),
		Index:       0,
	}
	ev, err := dec.Decode(log)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if ev == nil {
		t.Fatal("expected decoded event")
	}
	if ev.EventName != "Transfer" {
		t.Errorf("EventName = %s, want Transfer", ev.EventName)
	}
	if ev.Args["from"] == nil || ev.Args["to"] == nil || ev.Args["value"] == nil {
		t.Errorf("missing args: %+v", ev.Args)
	}
}

func TestRouter_Decode(t *testing.T) {
	dec, _ := NewABIDecoder(ERC20TransferABI)
	router := NewRouter()
	router.Register(ByTopicCount(3), dec)
	log := types.Log{
		Topics: []common.Hash{
			common.HexToHash("0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"),
			common.HexToHash("0x0000000000000000000000001111111111111111111111111111111111111111"),
			common.HexToHash("0x0000000000000000000000002222222222222222222222222222222222222222"),
		},
		Data: common.Hex2Bytes("0000000000000000000000000000000000000000000000000000000005f5e100"),
	}
	ev, err := router.Decode(log)
	if err != nil {
		t.Fatalf("router Decode: %v", err)
	}
	if ev == nil {
		t.Fatal("expected decoded event from router")
	}
	if ev.EventName != "Transfer" {
		t.Errorf("EventName = %s", ev.EventName)
	}
}
