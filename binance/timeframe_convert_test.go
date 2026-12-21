// toBinanceInterval — the vouch/serve contract: every timeframe GetTimeframes
// vouches (its tt.Timeframe.String() wire form) must convert, and the result
// must be an interval string Binance's REST/WS APIs actually accept.
// Regression: the map used lowercase "1d"/"3d"/"1w" while the wire form
// carries "1D"/"3D"/"1W" (trading.TimeUnit spells D/W/M uppercase) — the
// plugin advertised daily/weekly candles it then rejected.
package binance

import "testing"

// Binance's documented interval set (spot & USDM futures, REST and WS —
// https://developers.binance.com/docs/binance-spot-apis, minus "1s").
var binanceValid = map[string]bool{
	"1m": true, "3m": true, "5m": true, "15m": true, "30m": true,
	"1h": true, "2h": true, "4h": true, "6h": true, "8h": true, "12h": true,
	"1d": true, "3d": true, "1w": true, "1M": true,
}

func TestVouchedTimeframesConvertToBinanceIntervals(t *testing.T) {
	client := &Client{}

	for _, tf := range client.GetTimeframes() {
		wire := tf.String()
		got := client.toBinanceInterval(wire)
		if got == "" {
			t.Fatalf("vouched timeframe %q (wire form) converts to nothing — the picker offers candles the plugin rejects", wire)
		}
		if !binanceValid[got] {
			t.Fatalf("vouched timeframe %q maps to %q, which Binance does not accept", wire, got)
		}
	}
}

func TestWireFormSpellingsConvert(t *testing.T) {
	client := &Client{}

	// The wire form the host sends (tt.TimeUnit: D/W/M uppercase)…
	for tf, want := range map[string]string{
		"1D": "1d", "3D": "3d", "1W": "1w", "1M": "1M",
		"1m": "1m", "15m": "15m", "30m": "30m", "1h": "1h", "8h": "8h", "12h": "12h",
	} {
		if got := client.toBinanceInterval(tf); got != want {
			t.Errorf("toBinanceInterval(%q) = %q, want %q", tf, got, want)
		}
	}

	// …and the lowercase spellings, so either side of the wire behaves alike.
	for tf, want := range map[string]string{"1d": "1d", "3d": "3d", "1w": "1w"} {
		if got := client.toBinanceInterval(tf); got != want {
			t.Errorf("toBinanceInterval(%q) = %q, want %q", tf, got, want)
		}
	}

	if got := client.toBinanceInterval("2m"); got != "" {
		t.Errorf("toBinanceInterval(\"2m\") = %q, want \"\" (Binance has no 2m klines)", got)
	}
}
