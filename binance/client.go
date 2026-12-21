package binance

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	ex "github.com/plusev-terminal/go-plugin-common/v2/datasrc/exchange"
	"github.com/plusev-terminal/go-plugin-common/v2/logging"
	"github.com/plusev-terminal/go-plugin-common/v2/plugin"
	"github.com/plusev-terminal/go-plugin-common/v2/requester"
	rt "github.com/plusev-terminal/go-plugin-common/v2/requester/types"
	tt "github.com/plusev-terminal/go-plugin-common/v2/trading"
	"github.com/plusev-terminal/go-plugin-common/v2/utils"
)

type Client struct {
	log         *logging.Logger
	requester   rt.RequestDoer
	apiKey      string
	apiSecret   string
	spotBaseURL string
	umBaseURL   string
}

func NewClient(req *requester.Requester, baseURL string) *Client {
	return NewClientWithDoer(req, baseURL)
}

// NewClientWithDoer builds a client around any RequestDoer (the production
// host requester or a test double).
func NewClientWithDoer(doer rt.RequestDoer, baseURL string) *Client {
	return &Client{
		log:         logging.NewLogger("binance-datasource"),
		requester:   doer,
		spotBaseURL: baseURL,
		umBaseURL:   "https://fapi.binance.com",
	}
}

func (c *Client) SetCredentials(creds map[string]string) {
	c.apiKey = creds["apiKey"]
	c.apiSecret = creds["apiSecret"]
}

func (c *Client) GetConfigFields() []plugin.ConfigField {
	return []plugin.ConfigField{
		{
			Name:        "apiKey",
			Label:       "API Key",
			Type:        "text",
			Required:    false,
			Encrypt:     true,
			Mask:        true,
			Placeholder: "Your Binance API key",
			Description: "Binance API key (optional for public market data)",
		},
		{
			Name:        "apiSecret",
			Label:       "API Secret",
			Type:        "password",
			Required:    false,
			Encrypt:     true,
			Mask:        true,
			Placeholder: "Your Binance API secret",
			Description: "Binance API secret (optional for public market data)",
		},
	}
}

// GetMarkets returns available trading pairs
func (c *Client) GetMarkets() ([]tt.Market, error) {
	spotInfo, err := c.getSpotExchangeInfo()
	if err != nil {
		return nil, err
	}
	// futuresInfo, err := c.getFuturesExchangeInfo()
	// if err != nil {
	// 	return nil, err
	// }

	markets := make([]tt.Market, 0, len(spotInfo.Symbols))
	for _, s := range spotInfo.Symbols {
		if s.Status != "TRADING" {
			continue
		}

		markets = append(markets, parseBinanceSymbolToMarketInfo(s, tt.AssetTypeSpot))
	}

	// for _, s := range futuresInfo.Symbols {
	// 	if s.Status != "TRADING" {
	// 		continue
	// 	}

	// 	markets = append(markets, tt.Market{
	// 		Symbol:    s.Symbol,
	// 		Base:      s.BaseAsset,
	// 		Quote:     s.QuoteAsset,
	// 		AssetType: "futures",
	// 	})
	// }

	return markets, nil
}

// parseBinanceSymbolToMarketInfo converts one Binance symbol to tt.Market
func parseBinanceSymbolToMarketInfo(sym binanceSymbol, assetType tt.AssetType) tt.Market {
	mi := tt.Market{
		Symbol:    sym.Symbol,
		Base:      sym.BaseAsset,
		Quote:     sym.QuoteAsset,
		AssetType: assetType, // caller sets spot, perpetual, etc.
		Status:    sym.Status,
		Label:     fmt.Sprintf("%s/%s", sym.BaseAsset, sym.QuoteAsset),
	}

	// Process filters
	for _, f := range sym.Filters {
		switch f.FilterType {
		case "PRICE_FILTER":
			if f.TickSize != "" {
				mi.PriceTick = f.TickSize
			}
		case "LOT_SIZE":
			if f.StepSize != "" {
				mi.QuantityTick = f.StepSize
			}
			if f.MinQty != "" {
				mi.MinQuantity = f.MinQty
			}
			if f.MaxQty != "" {
				mi.MaxQuantity = f.MaxQty
			}
		case "MIN_NOTIONAL":
			if f.MinNotional != "" {
				mi.MinNotional = f.MinNotional
			} else if f.Notional != "" {
				mi.MinNotional = f.Notional
			}
		case "PERCENT_PRICE":
			// optional: multiplierUp / multiplierDown for price bands
		case "MARKET_LOT_SIZE":
			// similar to LOT_SIZE but for market orders
		}
	}

	// Futures-specific handling
	if sym.ContractSize != "" {
		mi.ContractSize = sym.ContractSize
	}
	// For linear USDT-margined perps, contractSize is usually "1" (implied)
	if assetType == tt.AssetTypePerpetual && mi.ContractSize == "" {
		mi.ContractSize = "1"
	}

	// Optional: derive precision for UI
	if mi.PriceTick != "" {
		mi.PricePrecision = countDecimalPlaces(mi.PriceTick)
	}
	if mi.QuantityTick != "" {
		mi.QuantityPrecision = countDecimalPlaces(mi.QuantityTick)
	}

	return mi
}

// Helper to count significant decimal places (e.g., "0.00100000" → 3).
// Keeps allocations near-zero and handles scientific notation if it appears.
func countDecimalPlaces(s string) int {
	if s == "" || s == "0" {
		return 0
	}

	// Handle scientific notation defensively.
	if strings.ContainsAny(s, "eE") {
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			// Use fixed format with enough precision for tick sizes.
			s = strconv.FormatFloat(f, 'f', 18, 64)
		}
	}

	i := strings.IndexByte(s, '.')
	if i < 0 {
		return 0
	}

	// Trim trailing zeros after the decimal point.
	j := len(s) - 1
	for j > i && s[j] == '0' {
		j--
	}
	if j == i {
		return 0
	}

	prec := j - i
	if prec > 12 {
		return 12
	}
	return prec
}

// GetTimeframes returns supported timeframes
func (c *Client) GetTimeframes() []tt.Timeframe {
	return []tt.Timeframe{
		{Value: 1, Unit: tt.Minutes},
		{Value: 3, Unit: tt.Minutes},
		{Value: 5, Unit: tt.Minutes},
		{Value: 15, Unit: tt.Minutes},
		{Value: 30, Unit: tt.Minutes},
		{Value: 1, Unit: tt.Hours},
		{Value: 2, Unit: tt.Hours},
		{Value: 4, Unit: tt.Hours},
		{Value: 6, Unit: tt.Hours},
		{Value: 8, Unit: tt.Hours},
		{Value: 12, Unit: tt.Hours},
		{Value: 1, Unit: tt.Days},
		{Value: 3, Unit: tt.Days},
		{Value: 1, Unit: tt.Weeks},
		{Value: 1, Unit: tt.Months},
	}
}

// GetOHLCV fetches historical OHLCV data
func (c *Client) GetOHLCV(req ex.GetOHLCVParams) ([]tt.OHLCVRecord, error) {
	return c.GetOHLCVWithAssetType(req, tt.AssetTypeSpot)
}

func (c *Client) GetOHLCVWithAssetType(req ex.GetOHLCVParams, assetType tt.AssetType) ([]tt.OHLCVRecord, error) {
	if assetType == "" {
		assetType = tt.AssetTypeSpot
	}

	interval := c.toBinanceInterval(req.Timeframe)

	if interval == "" {
		return nil, fmt.Errorf("unsupported timeframe: %s", req.Timeframe)
	}

	symbol := strings.TrimSpace(req.Market.Symbol)

	if symbol == "" {
		return nil, fmt.Errorf("market.symbol is required")
	}

	return c.getKlines(assetType, c.toBinanceSymbol(symbol), interval, req.StartTime, req.EndTime, req.Limit)
}

// PrepareStream prepares streaming connection setup
func (c *Client) PrepareStream(req plugin.StreamSetupRequest) (plugin.StreamSetupResponse, error) {
	// Caller-owned context (required).
	streamContext, _ := req.Parameters["streamContext"].(map[string]any)
	if streamContext == nil {
		c.log.InfoWithData("PrepareStream: missing streamContext", map[string]any{
			"streamID":   req.StreamID,
			"streamType": req.StreamType,
			"paramKeys":  keysOfAnyMap(req.Parameters),
		})
		return plugin.StreamSetupResponse{Success: false, Error: "streamContext is required"}, nil
	}

	ctxSymbol, _ := streamContext["symbol"].(string)
	ctxTimeframe, _ := streamContext["timeframe"].(string)
	ctxAssetTypeRaw, _ := streamContext["assetType"].(string)
	ctxSymbol = strings.TrimSpace(ctxSymbol)
	ctxTimeframe = strings.TrimSpace(ctxTimeframe)
	ctxAssetType := tt.AssetType(strings.TrimSpace(ctxAssetTypeRaw))
	if ctxAssetType == "" {
		ctxAssetType = tt.AssetTypeSpot
	}

	// Log what we got (helps debug host->plugin param encoding).
	c.log.InfoWithData("PrepareStream: received parameters", map[string]any{
		"streamID":        req.StreamID,
		"streamType":      req.StreamType,
		"paramKeys":       keysOfAnyMap(req.Parameters),
		"marketParamType": fmt.Sprintf("%T", req.Parameters["market"]),
		"timeframeParam":  req.Parameters["timeframe"],
		"ctxSymbol":       ctxSymbol,
		"ctxTimeframe":    ctxTimeframe,
		"ctxAssetType":    ctxAssetType,
	})

	if ctxSymbol == "" || ctxTimeframe == "" {
		return plugin.StreamSetupResponse{Success: false, Error: "streamContext.symbol and streamContext.timeframe are required"}, nil
	}

	interval := c.toBinanceInterval(ctxTimeframe)

	if interval == "" {
		return plugin.StreamSetupResponse{Success: false, Error: "unsupported timeframe"}, nil
	}

	// Binance WebSocket URL
	// We use the combined stream URL pattern or single stream
	// For simplicity, let's use the raw stream URL and send subscription
	wsURL := "wss://stream.binance.com:9443/ws"

	if isUSDMFutures(ctxAssetType) {
		wsURL = "wss://fstream.binance.com/ws"
	}

	// Subscription message
	streamName := fmt.Sprintf("%s@kline_%s", strings.ToLower(c.toBinanceSymbol(ctxSymbol)), interval)
	subMsg := map[string]any{
		"method": "SUBSCRIBE",
		"params": []string{streamName},
		"id":     time.Now().Unix(),
	}

	subMsgBytes, _ := json.Marshal(subMsg)

	return plugin.StreamSetupResponse{
		Success:      true,
		WebSocketURL: wsURL,
		InitialMessages: []string{
			string(subMsgBytes),
		},
		StreamContext: streamContext,
	}, nil
}

func keysOfAnyMap(m map[string]any) []string {
	if m == nil {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// HandleStreamMessage handles incoming WebSocket messages
func (c *Client) HandleStreamMessage(msg plugin.StreamMessageRequest) (plugin.StreamMessageResponse, error) {
	// Parse message
	// Binance kline stream format:
	// {
	//   "e": "kline",
	//   "E": 123456789,
	//   "s": "BNBBTC",
	//   "k": { ... }
	// }

	// Parse strategy:
	// 1) Unquote once if msg.Message itself is a JSON string containing JSON.
	// 2) Decode a small routing envelope to decide which full struct to unmarshal.
	// This keeps it easy to add more message types later.

	type klineEvent struct {
		Event  string `json:"e"`
		Symbol string `json:"s"`
		Kline  struct {
			StartTime int64  `json:"t"`
			CloseTime int64  `json:"T"`
			Symbol    string `json:"s"`
			Interval  string `json:"i"`
			Open      string `json:"o"`
			Close     string `json:"c"`
			High      string `json:"h"`
			Low       string `json:"l"`
			Volume    string `json:"v"`
			IsFinal   bool   `json:"x"`
		} `json:"k"`
	}

	var env map[string]any
	if err := json.Unmarshal(msg.Message, &env); err != nil {
		c.log.ErrorWithData("HandleStreamMessage: failed to unmarshal envelope", map[string]any{
			"error":   err.Error(),
			"message": string(msg.Message),
		})
		return plugin.IgnoreResponse(), nil
	}

	eventType := utils.GetValue("e", env, "")

	if eventType != "kline" {
		return plugin.IgnoreResponse(), nil
	}

	kline := utils.ExtractMap("k", env)
	if kline == nil {
		c.log.ErrorWithData("HandleStreamMessage: missing kline data", map[string]any{
			"message": string(msg.Message),
		})
		return plugin.IgnoreResponse(), nil
	}

	// Only the kline this stream subscribed for. The stream's subject is the
	// authority: a kline of another symbol or interval is never this stream's,
	// and a stream without a subject delivers nothing.
	symbol, _ := msg.StreamContext["symbol"].(string)
	timeframe, _ := msg.StreamContext["timeframe"].(string)

	eventSymbol := utils.GetValue("s", env, "")
	interval := utils.GetValue("i", kline, "")

	if !strings.EqualFold(eventSymbol, c.toBinanceSymbol(symbol)) || interval != c.toBinanceInterval(strings.TrimSpace(timeframe)) {
		return plugin.IgnoreResponse(), nil
	}

	openTime := utils.ExtractTime("t", kline).UTC().Unix()
	open := utils.GetValue("o", kline, "0")
	high := utils.GetValue("h", kline, "0")
	low := utils.GetValue("l", kline, "0")
	close := utils.GetValue("c", kline, "0")
	volume := utils.GetValue("v", kline, "0")
	isFinal := utils.GetValue("x", kline, false)

	// Convert to OHLCVRecord
	record := tt.OHLCVRecord{
		OpenTime: openTime,
		Open:     open,
		High:     high,
		Low:      low,
		Close:    close,
		Volume:   volume,
		IsClosed: isFinal,
	}

	return plugin.StreamResponse("ohlcv", record), nil
}

// HandleConnectionEvent handles connection events
func (c *Client) HandleConnectionEvent(event plugin.StreamConnectionEvent) (plugin.StreamConnectionResponse, error) {
	c.log.InfoWithData("WebSocket connection event", map[string]any{"eventType": event.EventType, "error": event.Error})
	return plugin.DefaultConnectionEventHandler(event), nil
}

// binanceIntervals maps PlusEV timeframes to Binance's exact interval
// strings (spot & USDM futures, REST and WS). Both spellings are accepted:
// the wire form carries tt.TimeUnit's uppercase "1D"/"3D"/"1W" (what
// GetTimeframes vouches and what the host sends), while lowercase
// "1d"/"3d"/"1w" also worked historically — accepting both keeps either
// side of the wire convertible. Vouch = serve: everything GetTimeframes
// lists must map to a real Binance interval (pinned by
// timeframe_convert_test.go).
var binanceIntervals = map[string]string{
	"1m": "1m", "3m": "3m", "5m": "5m", "15m": "15m", "30m": "30m",
	"1h": "1h", "2h": "2h", "4h": "4h", "6h": "6h", "8h": "8h", "12h": "12h",
	"1d": "1d", "1D": "1d",
	"3d": "3d", "3D": "3d",
	"1w": "1w", "1W": "1w",
	"1M": "1M",
}

// Helper to convert PlusEV timeframe to Binance interval
func (c *Client) toBinanceInterval(tf string) string {
	if interval, ok := binanceIntervals[tf]; ok {
		return interval
	}
	return ""
}

func (c *Client) toBinanceSymbol(symbol string) string {
	// PlusEV often uses BASE/QUOTE; Binance expects BASEQUOTE.
	return strings.ReplaceAll(strings.ToUpper(symbol), "/", "")
}

// isUSDMFutures reports whether at is served by the USDⓈ-M futures
// endpoints: linear perpetuals publish as "perpetual" and dated contracts as
// "futures" — both live on fapi.binance.com / fstream.binance.com, while
// "spot" stays on the spot hosts.
func isUSDMFutures(at tt.AssetType) bool {
	return at == tt.AssetTypePerpetual || at == tt.AssetTypeFutures
}

// ---- Private endpoints parity (account info, balances, orders) ----

type Balance struct {
	Asset  string `json:"asset"`
	Free   string `json:"free"`
	Locked string `json:"locked"`
}

type AccountInfo struct {
	CanTrade bool      `json:"canTrade"`
	Balances []Balance `json:"balances"`
}

func (c *Client) isAuthenticated() bool {
	return c.apiKey != "" && c.apiSecret != ""
}

func (c *Client) signedQuery(params map[string]string) string {
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	vals := url.Values{}
	for _, k := range keys {
		vals.Set(k, params[k])
	}

	query := vals.Encode()
	mac := hmac.New(sha256.New, []byte(c.apiSecret))
	mac.Write([]byte(query))
	sig := hex.EncodeToString(mac.Sum(nil))
	return query + "&signature=" + sig
}

func (c *Client) GetAccountInfo(assetType tt.AssetType) (*AccountInfo, error) {
	if !c.isAuthenticated() {
		return nil, fmt.Errorf("apiKey/apiSecret required")
	}
	if assetType == "" {
		assetType = tt.AssetTypeSpot
	}

	ts := strconv.FormatInt(time.Now().UnixMilli(), 10)
	path := "/api/v3/account"
	base := c.spotBaseURL
	if isUSDMFutures(assetType) {
		path = "/fapi/v2/account"
		base = c.umBaseURL
	}

	// Weights: /api/v3/account = 20, /fapi/v2/account = 5.
	// https://developers.binance.com/en/docs/catalog/core-trading-spot-trading/api/rest-api/account
	// https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/account
	cost := 20
	if isUSDMFutures(assetType) {
		cost = 5
	}

	query := c.signedQuery(map[string]string{"timestamp": ts})
	req := &rt.Request{
		Method: "GET",
		URL:    base + path + "?" + query,
		Cost:   cost,
		Headers: map[string]string{
			"X-MBX-APIKEY": c.apiKey,
		},
	}

	var resp AccountInfo
	_, err := c.requester.Send(req, &resp)
	if err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) GetBalances(assetType tt.AssetType) ([]Balance, error) {
	info, err := c.GetAccountInfo(assetType)
	if err != nil {
		return nil, err
	}
	// Futures /fapi/v2/account uses different schema; we keep spot balances parity here.
	return info.Balances, nil
}

type FuturesBalance struct {
	Asset              string `json:"asset"`
	Balance            string `json:"balance"`
	CrossWalletBalance string `json:"crossWalletBalance"`
	CrossUnPnl         string `json:"crossUnPnl"`
	AvailableBalance   string `json:"availableBalance"`
	MaxWithdrawAmount  string `json:"maxWithdrawAmount"`
}

func (c *Client) GetFuturesBalances() ([]FuturesBalance, error) {
	if !c.isAuthenticated() {
		return nil, fmt.Errorf("apiKey/apiSecret required")
	}
	params := map[string]string{
		"timestamp": strconv.FormatInt(time.Now().UnixMilli(), 10),
	}
	query := c.signedQuery(params)
	req := &rt.Request{
		Method: "GET",
		URL:    c.umBaseURL + "/fapi/v2/balance?" + query,
		Cost:   5, // weight 5: https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/account
		Headers: map[string]string{
			"X-MBX-APIKEY": c.apiKey,
		},
	}

	var resp []FuturesBalance
	_, err := c.requester.Send(req, &resp)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

type FuturesPositionRisk struct {
	Symbol           string `json:"symbol"`
	PositionAmt      string `json:"positionAmt"`
	EntryPrice       string `json:"entryPrice"`
	MarkPrice        string `json:"markPrice"`
	UnRealizedProfit string `json:"unRealizedProfit"`
	LiquidationPrice string `json:"liquidationPrice"`
	Leverage         string `json:"leverage"`
	MarginType       string `json:"marginType"`
	IsolatedMargin   string `json:"isolatedMargin"`
	PositionSide     string `json:"positionSide"`
	Notional         string `json:"notional"`
}

func (c *Client) GetFuturesPositions() ([]FuturesPositionRisk, error) {
	if !c.isAuthenticated() {
		return nil, fmt.Errorf("apiKey/apiSecret required")
	}
	params := map[string]string{
		"timestamp": strconv.FormatInt(time.Now().UnixMilli(), 10),
	}
	query := c.signedQuery(params)
	req := &rt.Request{
		Method: "GET",
		URL:    c.umBaseURL + "/fapi/v2/positionRisk?" + query,
		Cost:   5, // weight 5: https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade
		Headers: map[string]string{
			"X-MBX-APIKEY": c.apiKey,
		},
	}

	var resp []FuturesPositionRisk
	_, err := c.requester.Send(req, &resp)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

type SpotOrder struct {
	Symbol              string `json:"symbol"`
	OrderID             int64  `json:"orderId"`
	ClientOrderID       string `json:"clientOrderId"`
	Price               string `json:"price"`
	OrigQty             string `json:"origQty"`
	ExecutedQty         string `json:"executedQty"`
	CummulativeQuoteQty string `json:"cummulativeQuoteQty"`
	Status              string `json:"status"`
	TimeInForce         string `json:"timeInForce"`
	Type                string `json:"type"`
	Side                string `json:"side"`
	StopPrice           string `json:"stopPrice"`
	UpdateTime          int64  `json:"updateTime"`
	Time                int64  `json:"time"`
	IsWorking           bool   `json:"isWorking"`
	OrigQuoteOrderQty   string `json:"origQuoteOrderQty"`
}

func (c *Client) GetSpotOrders(symbol string, openOnly bool) ([]SpotOrder, error) {
	if !c.isAuthenticated() {
		return nil, fmt.Errorf("apiKey/apiSecret required")
	}

	// Weights: openOrders = 6 with a symbol / 80 without; allOrders = 20.
	// https://developers.binance.com/en/docs/catalog/core-trading-spot-trading/api/rest-api/account
	path := "/api/v3/openOrders"
	cost := 6
	if symbol == "" {
		cost = 80
	}
	if !openOnly {
		path = "/api/v3/allOrders"
		cost = 20
	}

	params := map[string]string{
		"timestamp": strconv.FormatInt(time.Now().UnixMilli(), 10),
	}
	if symbol != "" {
		params["symbol"] = c.toBinanceSymbol(symbol)
	}

	query := c.signedQuery(params)
	req := &rt.Request{
		Method: "GET",
		URL:    c.spotBaseURL + path + "?" + query,
		Cost:   cost,
		Headers: map[string]string{
			"X-MBX-APIKEY": c.apiKey,
		},
	}

	var resp []SpotOrder
	_, err := c.requester.Send(req, &resp)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

type FuturesOrder struct {
	Symbol        string `json:"symbol"`
	OrderID       int64  `json:"orderId"`
	ClientOrderID string `json:"clientOrderId"`
	Price         string `json:"price"`
	OrigQty       string `json:"origQty"`
	ExecutedQty   string `json:"executedQty"`
	CumQuote      string `json:"cumQuote"`
	Status        string `json:"status"`
	TimeInForce   string `json:"timeInForce"`
	Type          string `json:"type"`
	Side          string `json:"side"`
	PositionSide  string `json:"positionSide"`
	StopPrice     string `json:"stopPrice"`
	ReduceOnly    bool   `json:"reduceOnly"`
	WorkingType   string `json:"workingType"`
	ActivatePrice string `json:"activatePrice"`
	PriceRate     string `json:"priceRate"`
	UpdateTime    int64  `json:"updateTime"`
	Time          int64  `json:"time"`
}

func (c *Client) GetFuturesOrders(symbol string, openOnly bool) ([]FuturesOrder, error) {
	if !c.isAuthenticated() {
		return nil, fmt.Errorf("apiKey/apiSecret required")
	}

	// Weights: openOrders = 1 with a symbol / 40 without; allOrders = 5.
	// https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade
	path := "/fapi/v1/openOrders"
	cost := 1
	if symbol == "" {
		cost = 40
	}
	if !openOnly {
		path = "/fapi/v1/allOrders"
		cost = 5
	}

	params := map[string]string{
		"timestamp": strconv.FormatInt(time.Now().UnixMilli(), 10),
	}
	if symbol != "" {
		params["symbol"] = c.toBinanceSymbol(symbol)
	}

	query := c.signedQuery(params)
	req := &rt.Request{
		Method: "GET",
		URL:    c.umBaseURL + path + "?" + query,
		Cost:   cost,
		Headers: map[string]string{
			"X-MBX-APIKEY": c.apiKey,
		},
	}

	var resp []FuturesOrder
	_, err := c.requester.Send(req, &resp)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// ---- helpers ----

// ---- REST helpers (requester-based) ----

// Binance filter structures
type binanceFilter struct {
	FilterType    string `json:"filterType"`
	MinPrice      string `json:"minPrice,omitempty"`
	MaxPrice      string `json:"maxPrice,omitempty"`
	TickSize      string `json:"tickSize,omitempty"`
	MinQty        string `json:"minQty,omitempty"`
	MaxQty        string `json:"maxQty,omitempty"`
	StepSize      string `json:"stepSize,omitempty"`
	MinNotional   string `json:"minNotional,omitempty"` // spot
	Notional      string `json:"notional,omitempty"`    // sometimes used instead
	ApplyToMarket bool   `json:"applyToMarket,omitempty"`
	Limit         int    `json:"limit,omitempty"`
	MaxNumOrders  int    `json:"maxNumOrders,omitempty"`
	// add more if needed
}

type binanceSymbol struct {
	Symbol              string          `json:"symbol"`
	Status              string          `json:"status"`
	BaseAsset           string          `json:"baseAsset"`
	BaseAssetPrecision  int             `json:"baseAssetPrecision"`
	QuoteAsset          string          `json:"quoteAsset"`
	QuotePrecision      int             `json:"quotePrecision"` // deprecated
	QuoteAssetPrecision int             `json:"quoteAssetPrecision"`
	OrderTypes          []string        `json:"orderTypes"`
	IcebergAllowed      bool            `json:"icebergAllowed"`
	OcoAllowed          bool            `json:"ocoAllowed"`
	Filters             []binanceFilter `json:"filters"`

	// Futures-specific fields (present in fapi/dapi)
	ContractType string `json:"contractType,omitempty"` // PERPETUAL, CURRENT_QUARTER etc.
	ContractSize string `json:"contractSize,omitempty"` // e.g. "100" for coin-margined
	DeliveryDate int64  `json:"deliveryDate,omitempty"` // for dated futures
}

type spotExchangeInfoResponse struct {
	Symbols []binanceSymbol `json:"symbols"`
}

func (c *Client) getSpotExchangeInfo() (*spotExchangeInfoResponse, error) {
	req := &rt.Request{Method: "GET", URL: c.spotBaseURL + "/api/v3/exchangeInfo?showPermissionSets=false", Cost: 20, Headers: map[string]string{"Content-Type": "application/json"}} // weight 20: https://developers.binance.com/en/docs/catalog/core-trading-spot-trading/api/rest-api/general
	var resp spotExchangeInfoResponse
	_, err := c.requester.Send(req, &resp)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch spot exchangeInfo: %w", err)
	}
	return &resp, nil
}

type futuresExchangeInfoResponse struct {
	Symbols []struct {
		Symbol              string `json:"symbol"`
		Status              string `json:"status"`
		BaseAsset           string `json:"baseAsset"`
		QuoteAsset          string `json:"quoteAsset"`
		BaseAssetPrecision  int    `json:"baseAssetPrecision"`
		QuoteAssetPrecision int    `json:"quoteAssetPrecision"`
	} `json:"symbols"`
}

func (c *Client) getFuturesExchangeInfo() (*futuresExchangeInfoResponse, error) {
	req := &rt.Request{Method: "GET", URL: c.umBaseURL + "/fapi/v1/exchangeInfo", Cost: 1, Headers: map[string]string{"Content-Type": "application/json"}} // weight 1: https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data
	var resp futuresExchangeInfoResponse
	_, err := c.requester.Send(req, &resp)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch futures exchangeInfo: %w", err)
	}
	return &resp, nil
}

func (c *Client) getKlines(assetType tt.AssetType, symbol, interval string, start, end *time.Time, limit int) ([]tt.OHLCVRecord, error) {
	base := c.spotBaseURL
	path := "/api/v3/klines"
	if isUSDMFutures(assetType) {
		base = c.umBaseURL
		path = "/fapi/v1/klines"
	}

	q := url.Values{}
	q.Set("symbol", symbol)
	q.Set("interval", interval)
	if start != nil {
		q.Set("startTime", strconv.FormatInt(start.UnixMilli(), 10))
	}
	if end != nil {
		q.Set("endTime", strconv.FormatInt(end.UnixMilli(), 10))
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}

	// Request weights: spot klines are a flat 2; futures klines are tiered by
	// the limit parameter.
	// https://developers.binance.com/en/docs/catalog/core-trading-spot-trading/api/rest-api/market
	// https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data
	cost := 2
	if isUSDMFutures(assetType) {
		cost = futuresKlinesCost(limit)
	}

	req := &rt.Request{Method: "GET", URL: base + path + "?" + q.Encode(), Cost: cost, Headers: map[string]string{"Content-Type": "application/json"}}
	var raw [][]any
	_, err := c.requester.Send(req, &raw)
	if err != nil {
		return nil, err
	}

	records := make([]tt.OHLCVRecord, 0, len(raw))
	for _, row := range raw {
		// [0]=openTime(ms), [1]=open, [2]=high, [3]=low, [4]=close, [5]=volume
		if len(row) < 6 {
			continue
		}
		openTimeMs, _ := asInt64(row[0])
		records = append(records, tt.OHLCVRecord{
			OpenTime: openTimeMs / 1000,
			Open:     asString(row[1]),
			High:     asString(row[2]),
			Low:      asString(row[3]),
			Close:    asString(row[4]),
			Volume:   asString(row[5]),
			IsClosed: true,
		})
	}

	return records, nil
}

// futuresKlinesCost maps the /fapi/v1/klines limit parameter to its request
// weight: [1,100) = 1, [100,500) = 2, [500,1000] = 5, >1000 = 10. A limit of
// 0 means the API default of 500, which lands in the [500,1000] tier.
// https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data
func futuresKlinesCost(limit int) int {
	switch {
	case limit <= 0, limit >= 500 && limit <= 1000:
		return 5
	case limit < 100:
		return 1
	case limit < 500:
		return 2
	default:
		return 10
	}
}

func asString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	case json.Number:
		return t.String()
	default:
		return fmt.Sprintf("%v", v)
	}
}

func asInt64(v any) (int64, bool) {
	switch t := v.(type) {
	case float64:
		return int64(t), true
	case int64:
		return t, true
	case json.Number:
		i, err := t.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}
