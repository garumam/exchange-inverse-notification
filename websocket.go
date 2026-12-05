package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const delayBufferMaxUniqueItems = 50
const orderGroupCreatedTimeWindowMs = 2000 // 2 segundos para agrupar ordens pelo createdTime

// delayNotificationItem representa um item na lista de notificações do buffer de delay.
type delayNotificationItem struct {
	UpdatedTime      int64
	NotificationType string     // "orders_group", "simple_order", "cancelled_order", "order_moved", "untriggered_stop", "deactivated_stop", "stop_moved"
	Data             []OrderData
	OldPrice         float64    // para order_moved e stop_moved
	NewPrice         float64    // para order_moved e stop_moved
}

type WebSocketManager struct {
	accountManager               *AccountManager
	db                           *Database
	connections      map[int64]*WebSocketConnection
	mu               sync.RWMutex
	walletNotificationBuffers map[int64]*WalletNotification
	delayBuffers     map[int64]*DelayNotificationBuffer
	bufferMu                     sync.RWMutex
}

// DelayNotificationBuffer acumula ordens, stops e execuções quando notification_delay_seconds > 0.
type DelayNotificationBuffer struct {
	orders      map[string][]OrderData // orderId -> versões ordenadas por updatedTime
	stops       map[string][]OrderData // orderId -> versões ordenadas por updatedTime
	executions  []ExecutionData
	timer       *time.Timer
	accountID   int64
	delaySec    int
	mu          sync.Mutex
}

type WalletNotification struct {
	discordTimer *time.Timer // 15 min: notificação Discord (wallet)
	sheetsTimer  *time.Timer // 2 min: notificação Google Sheets
	mu           sync.Mutex
	accountID    int64
}

type WebSocketConnection struct {
	AccountID  int64
	Account    *BybitAccount
	Conn       *websocket.Conn
	StopChan   chan struct{}
	Running    bool
	mu         sync.Mutex
}

type BybitOrderMessage struct {
	ID           string      `json:"id"`
	Topic        string      `json:"topic"`
	CreationTime int64       `json:"creationTime"`
	Data         []OrderData `json:"data"`
}

type BybitExecutionMessage struct {
	ID           string          `json:"id"`
	Topic        string          `json:"topic"`
	CreationTime int64           `json:"creationTime"`
	Data         []ExecutionData `json:"data"`
}

type BybitPositionMessage struct {
	ID           string         `json:"id"`
	Topic        string         `json:"topic"`
	CreationTime int64          `json:"creationTime"`
	Data         []PositionData `json:"data"`
}

type BybitWalletMessage struct {
	ID           string       `json:"id"`
	Topic        string       `json:"topic"`
	CreationTime int64        `json:"creationTime"`
	Data         []WalletData `json:"data"`
}

type WalletData struct {
	AccountType            string        `json:"accountType"`
	AccountIMRate          string        `json:"accountIMRate"`
	AccountMMRate          string        `json:"accountMMRate"`
	TotalEquity            string        `json:"totalEquity"`
	TotalWalletBalance     string        `json:"totalWalletBalance"`
	TotalMarginBalance     string        `json:"totalMarginBalance"`
	TotalPerpUPL           string        `json:"totalPerpUPL"`
	TotalInitialMargin     string        `json:"totalInitialMargin"`
	TotalMaintenanceMargin string        `json:"totalMaintenanceMargin"`
	Coin                   []CoinBalance `json:"coin"`
}

type ExecutionData struct {
	Category      string `json:"category"`
	Symbol        string `json:"symbol"`
	ExecType      string `json:"execType"`
	ExecPrice     string `json:"execPrice"`
	ExecQty       string `json:"execQty"`
	ExecValue     string `json:"execValue"`
	Side          string `json:"side"`
	OrderID       string `json:"orderId"`
	OrderLinkID   string `json:"orderLinkId"`
	OrderType     string `json:"orderType"`
	CreateType    string `json:"createType"`
	MarkPrice     string `json:"markPrice"`
	ExecTime      string `json:"execTime"` // timestamp da execução em ms (API Bybit)
	MarginMode    string `json:"marginMode,omitempty"` // "cross" | "isolated" | "" (OKX hedge)
	ReduceOnly    bool   `json:"reduceOnly"`
}

type PositionData struct {
	Symbol          string `json:"symbol"`
	Side            string `json:"side"`
	Size            string `json:"size"`
	EntryPrice      string `json:"entryPrice"`
	MarkPrice       string `json:"markPrice"`
	PositionValue   string `json:"positionValue"`
	PositionIM      string `json:"positionIM"`
	PositionMM      string `json:"positionMM"`
	StopLoss        string `json:"stopLoss"`
	TakeProfit      string `json:"takeProfit"`
	Category        string `json:"category"`
	PositionStatus  string `json:"positionStatus"`
	MarginMode      string `json:"marginMode,omitempty"` // "cross" | "isolated" | "" (OKX hedge)
}

type CoinBalance struct {
	Coin            string `json:"coin"`
	Equity          string `json:"equity"`
	UsdValue        string `json:"usdValue"`
}

type OrderData struct {
	Category      string `json:"category"`
	OrderID       string `json:"orderId"`
	OrderLinkID   string `json:"orderLinkId"`
	Symbol        string `json:"symbol"`
	Side          string `json:"side"`
	OrderType     string `json:"orderType"`
	OrderStatus   string `json:"orderStatus"`
	CancelType    string `json:"cancelType"`
	RejectReason  string `json:"rejectReason"`
	Price         string `json:"price"`
	AvgPrice      string `json:"avgPrice"`
	Qty           string `json:"qty"`
	CreatedTime   string `json:"createdTime"`
	UpdatedTime   string `json:"updatedTime"`
	ReduceOnly    bool   `json:"reduceOnly"`
	StopOrderType string `json:"stopOrderType"`
	TriggerPrice  string `json:"triggerPrice"`
	CreateType    string `json:"createType"`
	MarginMode    string `json:"marginMode,omitempty"` // "cross" | "isolated" | "" (OKX hedge)
}

func NewWebSocketManager(db *Database, accountManager *AccountManager) *WebSocketManager {
	return &WebSocketManager{
		accountManager:   accountManager,
		db:               db,
		connections:      make(map[int64]*WebSocketConnection),
		walletNotificationBuffers: make(map[int64]*WalletNotification),
		delayBuffers:     make(map[int64]*DelayNotificationBuffer),
	}
}

// getDisplayPrice retorna o preço correto a ser exibido para uma ordem
// Se for Market e tiver avgPrice, usa avgPrice
// Se for Limit preenchido e tiver avgPrice, usa avgPrice
// Caso contrário, usa Price
func getDisplayPrice(order OrderData) string {
	// Se for Market e tiver avgPrice, usar avgPrice
	if order.OrderType == "Market" && order.AvgPrice != "" && order.AvgPrice != "0" {
		return order.AvgPrice
	}

	if order.OrderType == "Limit" && order.AvgPrice != "" && order.AvgPrice != "0" && (order.OrderStatus == "Filled" || order.OrderStatus == "PartiallyFilled") {
		return order.AvgPrice
	}
	// Caso contrário, usar Price
	return order.Price
}

// hasValidDisplayPrice retorna true se a ordem tem preço de exibição válido (> 0).
// Usado para evitar notificações com preço zerado (ex: Market sem avgPrice).
func hasValidDisplayPrice(order OrderData) bool {
	s := getDisplayPrice(order)
	if s == "" {
		return false
	}
	p, err := strconv.ParseFloat(s, 64)
	return err == nil && p != 0
}

// getCoinUsdValue retorna o UsdValue da Coin na wallet e true se encontrado e válido.
func getCoinUsdValue(wallet *WalletData, coin string) (float64, bool) {
	if wallet == nil {
		return 0, false
	}
	for _, c := range wallet.Coin {
		if c.Coin == coin {
			v, err := strconv.ParseFloat(c.UsdValue, 64)
			return v, err == nil && v > 0
		}
	}
	return 0, false
}

// orderPctOfWallet retorna a string de percentual (ex: " (12.5% do saldo em BTC)") ou "" se não houver wallet/coin/UsdValue.
func orderPctOfWallet(wallet *WalletData, symbol string, orderQtyUSD float64) string {
	coin := symbolToCoin(symbol)
	usdValue, ok := getCoinUsdValue(wallet, coin)
	if !ok || orderQtyUSD <= 0 {
		return ""
	}
	pct := (orderQtyUSD / usdValue) * 100
	return fmt.Sprintf(" (%.2f%% da carteira)", pct)
}

func (wsm *WebSocketManager) StartConnection(accountID int64) error {
	wsm.mu.Lock()
	defer wsm.mu.Unlock()

	if _, exists := wsm.connections[accountID]; exists {
		return fmt.Errorf("conexão já está ativa para esta conta")
	}

	account, err := wsm.accountManager.GetAccount(accountID)
	if err != nil {
		return err
	}

	wsConn := &WebSocketConnection{
		AccountID: accountID,
		Account:   account,
		StopChan:  make(chan struct{}),
		Running:   true,
	}

	wsm.connections[accountID] = wsConn

	// Marcar como ativa no banco
	if err := wsm.accountManager.SetConnectionActive(accountID, true); err != nil {
		// Erro silencioso - tentar novamente na próxima vez
	}

	// Iniciar conexão em goroutine com tratamento de panic
	go func() {
		defer func() {
			if r := recover(); r != nil {
				// Imprimir no stderr PRIMEIRO (antes de tentar qualquer coisa)
				fmt.Fprintf(os.Stderr, "\n=== ERRO FATAL ===\n")
				fmt.Fprintf(os.Stderr, "A aplicação encontrou um erro fatal ao iniciar o monitoramento da conta '%s' (ID: %d)\n", account.Name, accountID)
				fmt.Fprintf(os.Stderr, "Erro: %v\n", r)
				
				// Tentar logar o panic (mas não bloquear se falhar)
				func() {
					defer func() {
						if r2 := recover(); r2 != nil {
							fmt.Fprintf(os.Stderr, "ERRO ao tentar logar o panic: %v\n", r2)
						}
					}()
					logger, _ := getLogger(accountID, account.Name)
					if logger != nil {
						logger.Log("PANIC fatal em runConnection (goroutine): %v", r)
					}
				}()
				
				// Tentar obter caminho do log (usar padrão comum)
				var logPath string
				if dataDir := os.Getenv("DATA_DIR"); dataDir != "" {
					logPath = filepath.Join(dataDir, "logs", fmt.Sprintf("account_%d.log", accountID))
				} else {
					logPath = filepath.Join("data", "logs", fmt.Sprintf("account_%d.log", accountID))
				}
				fmt.Fprintf(os.Stderr, "Verifique os logs em: %s\n", logPath)
				fmt.Fprintf(os.Stderr, "==================\n\n")
			}
		}()
		
		wsm.runConnection(wsConn)
	}()

	return nil
}

func (wsm *WebSocketManager) StopConnection(accountID int64) {
	wsm.mu.Lock()
	defer wsm.mu.Unlock()

	conn, exists := wsm.connections[accountID]
	if !exists {
		return
	}

	conn.mu.Lock()
	if conn.Running {
		close(conn.StopChan)
		conn.Running = false
		if conn.Conn != nil {
			conn.Conn.Close()
		}
	}
	conn.mu.Unlock()

	delete(wsm.connections, accountID)

	// Limpar buffers
	wsm.bufferMu.Lock()
	if walletNotificationBuffer, exists := wsm.walletNotificationBuffers[accountID]; exists {
		walletNotificationBuffer.mu.Lock()
		if walletNotificationBuffer.discordTimer != nil {
			walletNotificationBuffer.discordTimer.Stop()
		}
		if walletNotificationBuffer.sheetsTimer != nil {
			walletNotificationBuffer.sheetsTimer.Stop()
		}
		walletNotificationBuffer.mu.Unlock()
		delete(wsm.walletNotificationBuffers, accountID)
	}
	if delayBuf, exists := wsm.delayBuffers[accountID]; exists {
		delayBuf.mu.Lock()
		if delayBuf.timer != nil {
			delayBuf.timer.Stop()
		}
		delayBuf.mu.Unlock()
		delete(wsm.delayBuffers, accountID)
	}
	wsm.bufferMu.Unlock()

	// Fechar logger
	closeLogger(accountID)

	// Remover do banco
	wsm.accountManager.SetConnectionActive(accountID, false)
}

func (wsm *WebSocketManager) StopAll() {
	wsm.mu.Lock()
	defer wsm.mu.Unlock()

	for accountID, conn := range wsm.connections {
		conn.mu.Lock()
		if conn.Running {
			close(conn.StopChan)
			conn.Running = false
			if conn.Conn != nil {
				conn.Conn.Close()
			}
		}
		conn.mu.Unlock()

		wsm.accountManager.SetConnectionActive(accountID, false)
	}

	wsm.connections = make(map[int64]*WebSocketConnection)
}

func (wsm *WebSocketManager) IsConnectionActive(accountID int64) bool {
	wsm.mu.RLock()
	defer wsm.mu.RUnlock()

	conn, exists := wsm.connections[accountID]
	return exists && conn.Running
}

func (wsm *WebSocketManager) StartAllConnections() error {
	accounts, err := wsm.accountManager.ListAccounts()
	if err != nil {
		return err
	}

	for _, account := range accounts {
		if account.Active {
			if err := wsm.StartConnection(account.ID); err != nil {
				// Erro já será logado pelo logger na função StartConnection
			}
		}
	}

	return nil
}

func (wsm *WebSocketManager) RestoreConnections() error {
	accountIDs, err := wsm.accountManager.GetActiveConnections()
	if err != nil {
		return err
	}

	for _, accountID := range accountIDs {
		if err := wsm.StartConnection(accountID); err != nil {
			// Erro já será logado pelo logger na função StartConnection
		} else {
			// Conexão restaurada - já será logado pelo logger
		}
	}

	return nil
}

func (wsm *WebSocketManager) runConnection(wsConn *WebSocketConnection) {
	// Capturar panics para evitar crash silencioso
	defer func() {
		if r := recover(); r != nil {
			// Imprimir no stderr PRIMEIRO
			fmt.Fprintf(os.Stderr, "[PANIC] runConnection para conta %d: %v\n", wsConn.AccountID, r)
			
			// Tentar logar o panic (mas não bloquear se falhar)
			func() {
				defer func() {
					if r2 := recover(); r2 != nil {
						fmt.Fprintf(os.Stderr, "ERRO ao tentar logar o panic: %v\n", r2)
					}
				}()
				logger, _ := getLogger(wsConn.AccountID, wsConn.Account.Name)
				if logger != nil {
					logger.Log("PANIC em runConnection: %v", r)
				}
			}()
			
			// Re-throw para que seja visível
			panic(r)
		}
	}()

	maxRetries := 999999 // Reconexão infinita
	retryDelay := time.Second * 5
	maxRetryDelay := time.Minute * 1
	initialRetryDelay := retryDelay

	logger, err := getLogger(wsConn.AccountID, wsConn.Account.Name)
	if err != nil {
		// Se não conseguir criar logger, pelo menos imprimir no stderr
		fmt.Fprintf(os.Stderr, "ERRO: Não foi possível criar logger para conta %d: %v\n", wsConn.AccountID, err)
	}

	consecutiveFailures := 0
	maxConsecutiveFailures := 10 // Após 10 falhas consecutivas, fazer limpeza forçada

	for retry := 0; retry < maxRetries; retry++ {
		select {
		case <-wsConn.StopChan:
			return
		default:
		}

		// Limpar conexão antiga antes de tentar nova conexão
		wsConn.mu.Lock()
		if wsConn.Conn != nil {
			// Fechar conexão antiga silenciosamente
			wsConn.Conn.Close()
			wsConn.Conn = nil
		}
		wsConn.mu.Unlock()

		// Se houver muitas falhas consecutivas, fazer uma limpeza mais agressiva
		if consecutiveFailures >= maxConsecutiveFailures {
			if logger != nil {
				logger.Log("⚠️ Muitas falhas consecutivas (%d), fazendo limpeza forçada e aguardando antes de reconectar...", consecutiveFailures)
			}
			// Resetar delay e aguardar mais tempo
			retryDelay = initialRetryDelay
			consecutiveFailures = 0
			select {
			case <-wsConn.StopChan:
				return
			case <-time.After(30 * time.Second):
			}
		}

		// Canal para receber sinal de sucesso da conexão
		successChan := make(chan bool, 1)
		
		// Iniciar conexão em goroutine para poder receber o sinal de sucesso
		errChan := make(chan error, 1)
		go func() {
			errChan <- wsm.connectAndListen(wsConn, successChan)
		}()

		// Aguardar sinal de sucesso ou erro
		select {
		case <-wsConn.StopChan:
			return
		case success := <-successChan:
			if success {
				// Conexão estabelecida com sucesso - resetar contadores e delays
				consecutiveFailures = 0
				retryDelay = initialRetryDelay
				retry = -1 // Resetar para -1 para que após retry++ volte para 0
				// if logger != nil {
				// 	logger.Log("✅ Conexão estabelecida com sucesso, retry resetado")
				// }
			}
			// Continuar para aguardar erro da conexão (quando ela cair)
		case err := <-errChan:
			// Erro antes de estabelecer conexão
			if err != nil {
				// Verificar se foi parado manualmente
				select {
				case <-wsConn.StopChan:
					return
				default:
				}

				consecutiveFailures++
				if logger != nil {
					logger.Log("Erro na conexão WebSocket (tentativa %d, falhas consecutivas: %d): %v", retry+1, consecutiveFailures, err)
				}

				// Exponential backoff com limite máximo
				select {
				case <-wsConn.StopChan:
					return
				case <-time.After(retryDelay):
					if retryDelay < maxRetryDelay {
						retryDelay *= 2
					}
				}
				continue
			}
		}

		// Aguardar erro da conexão (quando ela cair)
		select {
		case <-wsConn.StopChan:
			return
		case err := <-errChan:
			if err != nil {
				// Verificar se foi parado manualmente
				select {
				case <-wsConn.StopChan:
					return
				default:
				}

				consecutiveFailures++
				if logger != nil {
					logger.Log("Erro na conexão WebSocket (tentativa %d, falhas consecutivas: %d): %v", retry+1, consecutiveFailures, err)
				}

				// Exponential backoff com limite máximo
				select {
				case <-wsConn.StopChan:
					return
				case <-time.After(retryDelay):
					if retryDelay < maxRetryDelay {
						retryDelay *= 2
					}
				}
			} else {
				// Conexão fechada normalmente, verificar se deve reconectar
				select {
				case <-wsConn.StopChan:
					return
				default:
					// Reconectar após um delay curto
					if logger != nil {
						logger.Log("Conexão fechada, tentando reconectar...")
					}
					time.Sleep(initialRetryDelay)
				}
			}
		}
	}
}

// connectAndListen despacha para a implementação da plataforma (Bybit ou OKX).
func (wsm *WebSocketManager) connectAndListen(wsConn *WebSocketConnection, successChan chan<- bool) (err error) {
	if wsConn.Account.Platform == "okx" {
		return wsm.connectAndListenOKX(wsConn, successChan)
	}
	return wsm.connectAndListenBybit(wsConn, successChan)
}

func (wsm *WebSocketManager) pingLoop(conn *websocket.Conn, stopChan chan struct{}) {
	// Capturar panics
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(os.Stderr, "PANIC em pingLoop: %v\n", r)
		}
	}()

	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-stopChan:
			return
		case <-ticker.C:
			// Verificar se o canal foi fechado antes de tentar escrever
			select {
			case <-stopChan:
				return
			default:
			}
			
			conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				// Erro ao enviar ping, a conexão será detectada no loop principal
				// Não fazer nada, apenas retornar para parar o loop
				return
			}
		}
	}
}

func (wsm *WebSocketManager) handleMessage(wsConn *WebSocketConnection, message []byte) {
	// Capturar panics para evitar crash silencioso
	defer func() {
		if r := recover(); r != nil {
			logger, _ := getLogger(wsConn.AccountID, wsConn.Account.Name)
			if logger != nil {
				logger.Log("PANIC em handleMessage: %v", r)
			} else {
				fmt.Fprintf(os.Stderr, "PANIC em handleMessage (conta %d): %v\n", wsConn.AccountID, r)
			}
		}
	}()

	logger, logErr := getLogger(wsConn.AccountID, wsConn.Account.Name)
	if logErr != nil {
		fmt.Fprintf(os.Stderr, "ERRO: Não foi possível criar logger em handleMessage para conta %d: %v\n", wsConn.AccountID, logErr)
	}

	// Tentar parsear como mensagem de controle primeiro
	var controlMsg map[string]interface{}
	if err := json.Unmarshal(message, &controlMsg); err == nil {
		if op, ok := controlMsg["op"].(string); ok {
			if op == "auth" {
				if logger != nil {
					logger.Log("[DEBUG] Resposta de autenticação: %v", controlMsg)
				}
				return
			}
			if op == "subscribe" {
				if success, ok := controlMsg["success"].(bool); ok && success {
					// if logger != nil {
					// 	logger.Log("✅ Inscrição nos tópicos confirmada!")
					// }
				} else {
					if logger != nil {
						logger.Log("⚠️ Inscrição pode ter falhado: %v", controlMsg)
					}
				}
				return
			}
			if op == "ping" || op == "pong" {
				// Pings/pongs são normais, não logar
				return
			}
		}
		// Se tem campo "topic", pode ser uma mensagem de dados
		if topic, ok := controlMsg["topic"].(string); ok {
			if logger != nil {
				logger.Log("[DEBUG] Mensagem com tópico recebida: topic=%s", topic)
			}
		}
	}

	// Tentar parsear como mensagem de order
	var orderMsg BybitOrderMessage
	if err := json.Unmarshal(message, &orderMsg); err == nil && orderMsg.Topic == "order" {
		wsm.handleOrderMessage(wsConn, orderMsg)
		return
	}

	// Tentar parsear como mensagem de execution
	var execMsg BybitExecutionMessage
	if err := json.Unmarshal(message, &execMsg); err == nil && execMsg.Topic == "execution" {
		wsm.handleExecutionMessage(wsConn, execMsg)
		return
	}

	// Tentar parsear como mensagem de position
	var posMsg BybitPositionMessage
	if err := json.Unmarshal(message, &posMsg); err == nil && posMsg.Topic == "position" {
		wsm.handlePositionMessage(wsConn, posMsg)
		return
	}

	// Tentar parsear como mensagem de wallet
	var walletMsg BybitWalletMessage
	if err := json.Unmarshal(message, &walletMsg); err == nil && walletMsg.Topic == "wallet" {
		wsm.handleWalletMessage(wsConn, walletMsg)
		return
	}
}

func (wsm *WebSocketManager) handleOrderMessage(wsConn *WebSocketConnection, orderMsg BybitOrderMessage) {
	// Capturar panics
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(os.Stderr, "[PANIC] handleOrderMessage para conta %d: %v\n", wsConn.AccountID, r)
			func() {
				defer func() {
					if r2 := recover(); r2 != nil {
						fmt.Fprintf(os.Stderr, "ERRO ao tentar logar panic: %v\n", r2)
					}
				}()
				logger, _ := getLogger(wsConn.AccountID, wsConn.Account.Name)
				if logger != nil {
					logger.Log("PANIC em handleOrderMessage: %v", r)
				}
			}()
		}
	}()

	logger, _ := getLogger(wsConn.AccountID, wsConn.Account.Name)

	if logger != nil {
		logger.Log("[DEBUG] Mensagem de order recebida! Total de ordens: %d", len(orderMsg.Data))
	}

	for _, orderData := range orderMsg.Data {
		if logger != nil {
			jsonData, _ := json.Marshal(orderData)
			logger.Log("[DEBUG] Processando ordem - Category: %s, Status: %s, Symbol: %s | JSON: %s",
				orderData.Category, orderData.OrderStatus, orderData.Symbol, string(jsonData))
		}

		// Processar apenas ordens inverse
		if orderData.Category != "inverse" {
			if logger != nil {
				logger.Log("[DEBUG] Ordem ignorada - não é inverse (category: %s)", orderData.Category)
			}
			continue
		}

		// Ignorar ordens com rejectReason diferente de EC_NoError
		// Isso evita processar mensagens duplicadas quando uma ordem é executada
		// e ao mesmo tempo há uma tentativa de cancelamento
		if orderData.RejectReason != "" && orderData.RejectReason != "EC_NoError" && orderData.RejectReason != "EC_PerCancelRequest" {
			if logger != nil {
				logger.Log("[DEBUG] Ordem ignorada - rejectReason diferente de EC_NoError: %s", orderData.RejectReason)
			}
			continue
		}

		if orderData.OrderStatus == "Untriggered" {
			wsm.addStopToDelayBuffer(wsConn.AccountID, orderData, wsConn)
			continue
		}
		if orderData.OrderStatus == "Deactivated" {
			wsm.addStopToDelayBuffer(wsConn.AccountID, orderData, wsConn)
			continue
		}
		if orderData.CreateType == "CreateByStopOrder" || orderData.CreateType == "CreateByPartialStopLoss" || orderData.OrderStatus == "Triggered" {
			if logger != nil {
				logger.Log("[DEBUG] Ordem ignorada - CreateByStopOrder | CreateByPartialStopLoss | Triggered (status: %s)", orderData.OrderStatus)
			}
			continue
		}
		// Todas as ordens (New, Filled, Cancelled, etc.) vão para o buffer de delay
		wsm.addOrderToDelayBuffer(wsConn.AccountID, orderData, wsConn)

	}
}

// hedgeIntentSuffix retorna o aviso de intenção da ordem/stop em modo hedge.
// Em one-way retorna vazio.
func hedgeIntentSuffix(side string, reduceOnly, oneWayMode bool) string {
	if oneWayMode {
		return ""
	}
	switch {
	case side == "Buy" && !reduceOnly:
		return " (aumentar LONG)"
	case side == "Buy" && reduceOnly:
		return " (reduzir SHORT)"
	case side == "Sell" && !reduceOnly:
		return " (aumentar SHORT)"
	case side == "Sell" && reduceOnly:
		return " (reduzir LONG)"
	}
	return ""
}

// formatOrderGroupMessage formata uma mensagem para um grupo de ordens (uma ou várias). Usado por processDelayBuffer.
// wallet: última wallet da conta (pode ser nil); se tiver Coin da moeda da ordem, inclui % em relação ao UsdValue da Coin.
func formatOrderGroupMessage(wallet *WalletData, groupOrders []OrderData, oneWayMode bool) string {
	if len(groupOrders) == 0 {
		return ""
	}
	firstOrder := groupOrders[0]
	reducePrefix := ""
	if firstOrder.ReduceOnly {
		reducePrefix = "Reduce "
	}
	intentSuffix := hedgeIntentSuffix(firstOrder.Side, firstOrder.ReduceOnly, oneWayMode)
	var minPrice, maxPrice float64
	var totalQty float64
	var coinQty float64 // para preço médio ponderado: soma(preço * qty)
	for i, order := range groupOrders {
		priceStr := getDisplayPrice(order)
		price, err := strconv.ParseFloat(priceStr, 64)
		if err != nil {
			continue
		}
		qty, err := strconv.ParseFloat(order.Qty, 64)
		if err != nil {
			continue
		}
		if i == 0 {
			minPrice, maxPrice = price, price
		} else {
			if price < minPrice {
				minPrice = price
			}
			if price > maxPrice {
				maxPrice = price
			}
		}
		totalQty += qty
		coinQty += qty / price
	}
	var avgPrice float64
	if totalQty > 0 {
		avgPrice = totalQty / coinQty
	}
	pctSuffix := orderPctOfWallet(wallet, firstOrder.Symbol, totalQty)
	displayPrice := getDisplayPrice(firstOrder)
	var orderIcon string
	if firstOrder.Side == "Buy" {
		orderIcon = "🟢"
	} else {
		orderIcon = "🔴"
	}
	if len(groupOrders) == 1 {
		return fmt.Sprintf("%s Nova ordem aberta - %s %s%s %s @ %s (Qty: %s USD)%s%s%s",
			orderIcon, firstOrder.Symbol, reducePrefix, firstOrder.Side, firstOrder.OrderType, displayPrice, formatPriceCoin(totalQty), pctSuffix, marginModeSuffix(firstOrder.MarginMode), intentSuffix)
	}
	modeSuffix := marginModeSuffix(commonMarginMode(groupOrders))
	if minPrice == maxPrice {
		return fmt.Sprintf("%s %d ordens %s%s %s agrupadas - %s @ %s (Qty Total: %s USD)%s%s%s",
			orderIcon, len(groupOrders), reducePrefix, firstOrder.Side, firstOrder.OrderType, firstOrder.Symbol, displayPrice, formatPriceCoin(totalQty), pctSuffix, modeSuffix, intentSuffix)
	}

	return fmt.Sprintf("%s %d ordens %s%s %s agrupadas - %s\n   Range: %s até %s (Preço médio: %s)\n   Qty Total: %s USD%s%s%s",
		orderIcon, len(groupOrders), reducePrefix, firstOrder.Side, firstOrder.OrderType, firstOrder.Symbol,
		formatPriceCoin(minPrice), formatPriceCoin(maxPrice), formatPriceCoin(avgPrice), formatPriceCoin(totalQty), pctSuffix, modeSuffix, intentSuffix)
}

// formatOrderMovedMessage formata mensagem de ordem movida (preço alterado). Usado por processDelayBuffer.
func formatOrderMovedMessage(order OrderData, oldPrice, newPrice float64, wallet *WalletData, oneWayMode bool) string {
	reducePrefix := ""
	if order.ReduceOnly {
		reducePrefix = "Reduce "
	}
	var orderIcon string
	if order.Side == "Buy" {
		orderIcon = "🟢"
	} else {
		orderIcon = "🔴"
	}
	qty, _ := strconv.ParseFloat(order.Qty, 64)
	pctSuffix := orderPctOfWallet(wallet, order.Symbol, qty)
	intentSuffix := hedgeIntentSuffix(order.Side, order.ReduceOnly, oneWayMode)
	return fmt.Sprintf("📝 %s Ordem movida - %s %s%s %s%s\n   Preço: %s → %s (Qty: %s USD)%s%s",
		orderIcon, order.Symbol, reducePrefix, order.Side, order.OrderType, marginModeSuffix(order.MarginMode), formatPriceCoin(oldPrice), formatPriceCoin(newPrice), formatPriceCoin(qty), pctSuffix, intentSuffix)
}

// formatCancelMessage formata mensagem de cancelamentos agrupados.
func formatCancelMessage(orders []OrderData, oneWayMode bool) string {
	if len(orders) == 0 {
		return ""
	}
	parts := []string{fmt.Sprintf("❌ %d ordens canceladas:", len(orders))}
	for _, order := range orders {
		reducePrefix := ""
		if order.ReduceOnly {
			reducePrefix = "Reduce "
		}
		displayPrice := getDisplayPrice(order)
		intentSuffix := hedgeIntentSuffix(order.Side, order.ReduceOnly, oneWayMode)
		parts = append(parts, fmt.Sprintf("  • %s %s%s %s @ %s%s%s",
			order.Symbol, reducePrefix, order.Side, order.OrderType, displayPrice, marginModeSuffix(order.MarginMode), intentSuffix))
	}
	return strings.Join(parts, "\n")
}

// formatStopOrderMessage formata mensagem de stop Untriggered.
func formatStopOrderMessage(order OrderData, wallet *WalletData, oneWayMode bool) string {
	reducePrefix := ""
	if order.ReduceOnly {
		reducePrefix = "Reduce "
	}

	// Converter triggerPrice e qty para float para formatação
	triggerPrice, err := strconv.ParseFloat(order.TriggerPrice, 64)
	if err != nil {
		triggerPrice = 0
	}

	qty, err := strconv.ParseFloat(order.Qty, 64)
	if err != nil {
		qty = 0
	}

	formattedQty := formatPriceCoin(qty)
	mensagemQty := "(Qty: " + formattedQty + " USD)"
	if formattedQty == "0" {
		mensagemQty = "(Qty: 100% da posição)"
	}
	pctSuffix := orderPctOfWallet(wallet, order.Symbol, qty)
	var stopIcon string
	if order.Side == "Buy" {
		stopIcon = "🟢"
	} else {
		stopIcon = "🔴"
	}
	stopTypeSuffix := formatStopOrderTypeSuffix(order.StopOrderType)
	intentSuffix := hedgeIntentSuffix(order.Side, order.ReduceOnly, oneWayMode)
	return fmt.Sprintf("%s Stop %s%s %s - %s @ %s %s%s%s%s%s",
		stopIcon, reducePrefix, order.Side, order.OrderType, order.Symbol, formatPriceCoin(triggerPrice), mensagemQty, pctSuffix, stopTypeSuffix, marginModeSuffix(order.MarginMode), intentSuffix)
}

// formatStopMovedMessage formata mensagem de stop movido (trigger price alterado). Usado por processDelayBuffer.
func formatStopMovedMessage(order OrderData, oldPrice, newPrice float64, wallet *WalletData, oneWayMode bool) string {
	reducePrefix := ""
	if order.ReduceOnly {
		reducePrefix = "Reduce "
	}
	qty, _ := strconv.ParseFloat(order.Qty, 64)
	formattedQty := formatPriceCoin(qty)
	mensagemQty := "(Qty: " + formattedQty + " USD)"
	if formattedQty == "0" {
		mensagemQty = "(Qty: 100% da posição)"
	}
	pctSuffix := orderPctOfWallet(wallet, order.Symbol, qty)
	var stopIcon string
	if order.Side == "Buy" {
		stopIcon = "🟢"
	} else {
		stopIcon = "🔴"
	}
	stopTypeSuffix := formatStopOrderTypeSuffix(order.StopOrderType)
	intentSuffix := hedgeIntentSuffix(order.Side, order.ReduceOnly, oneWayMode)
	return fmt.Sprintf("📝 %s Stop movido - %s %s%s %s%s%s\n   Preço: %s → %s %s%s%s",
		stopIcon, order.Symbol, reducePrefix, order.Side, order.OrderType, stopTypeSuffix, marginModeSuffix(order.MarginMode), formatPriceCoin(oldPrice), formatPriceCoin(newPrice), mensagemQty, pctSuffix, intentSuffix)
}

// formatStopCancellationMessage formata mensagem de stop cancelado (Deactivated).
func formatStopCancellationMessage(order OrderData, oneWayMode bool) string {
	reducePrefix := ""
	if order.ReduceOnly {
		reducePrefix = "Reduce "
	}

	// Converter triggerPrice e qty para float para formatação
	triggerPrice, err := strconv.ParseFloat(order.TriggerPrice, 64)
	if err != nil {
		triggerPrice = 0
	}

	qty, err := strconv.ParseFloat(order.Qty, 64)
	if err != nil {
		qty = 0
	}

	formattedQty := formatPriceCoin(qty)
	mensagemQty := "(Qty: " + formattedQty + " USD)"
	if formattedQty == "0" {
		mensagemQty = "(Qty: 100% da posição)"
	}
	var stopIcon string
	if order.Side == "Buy" {
		stopIcon = "🟢"
	} else {
		stopIcon = "🔴"
	}
	stopTypeSuffix := formatStopOrderTypeSuffix(order.StopOrderType)
	intentSuffix := hedgeIntentSuffix(order.Side, order.ReduceOnly, oneWayMode)
	return fmt.Sprintf("❌ %s Stop %s%s %s **CANCELADO** - %s @ %s %s%s%s%s",
		stopIcon, reducePrefix, order.Side, order.OrderType, order.Symbol, formatPriceCoin(triggerPrice), mensagemQty, stopTypeSuffix, marginModeSuffix(order.MarginMode), intentSuffix)
}

// formatStopOrderTypeSuffix retorna o sufixo de tipo de stop para mensagem.
// Não exibe quando vazio ou quando for o tipo genérico "Stop".
func formatStopOrderTypeSuffix(stopOrderType string) string {
	value := strings.TrimSpace(stopOrderType)
	if value == "" || strings.EqualFold(value, "Stop") {
		return ""
	}
	return fmt.Sprintf(" (Tipo: %s)", value)
}

// sortOrderVersionsByUpdatedTime ordena in-place por updatedTime (ms) crescente.
func sortOrderVersionsByUpdatedTime(versions []OrderData) {
	if len(versions) <= 1 {
		return
	}
	// sort.Slice
	for i := 0; i < len(versions); i++ {
		for j := i + 1; j < len(versions); j++ {
			ti, _ := strconv.ParseInt(versions[i].UpdatedTime, 10, 64)
			tj, _ := strconv.ParseInt(versions[j].UpdatedTime, 10, 64)
			if ti > tj {
				versions[i], versions[j] = versions[j], versions[i]
			}
		}
	}
}

func (wsm *WebSocketManager) getOrCreateDelayBuffer(accountID int64, delaySec int) *DelayNotificationBuffer {
	buf, exists := wsm.delayBuffers[accountID]
	if !exists {
		buf = &DelayNotificationBuffer{
			orders:     make(map[string][]OrderData),
			stops:      make(map[string][]OrderData),
			executions: []ExecutionData{},
			accountID:  accountID,
			delaySec:   delaySec,
		}
		wsm.delayBuffers[accountID] = buf
	}
	return buf
}

func (wsm *WebSocketManager) addOrderToDelayBuffer(accountID int64, order OrderData, wsConn *WebSocketConnection) {
	delaySec := wsConn.Account.NotificationDelaySeconds
	if delaySec <= 0 {
		delaySec = 2
	}
	wsm.bufferMu.Lock()
	buf := wsm.getOrCreateDelayBuffer(accountID, delaySec)
	wsm.bufferMu.Unlock()

	buf.mu.Lock()
	buf.orders[order.OrderID] = append(buf.orders[order.OrderID], order)
	sortOrderVersionsByUpdatedTime(buf.orders[order.OrderID])
	uniqueCount := len(buf.orders) + len(buf.stops) + len(buf.executions)
	if buf.timer != nil {
		buf.timer.Stop()
		buf.timer = nil
	}
	if uniqueCount >= delayBufferMaxUniqueItems {
		buf.mu.Unlock()
		go wsm.processDelayBuffer(accountID, wsConn)
		return
	}
	buf.timer = time.AfterFunc(time.Duration(delaySec)*time.Second, func() {
		defer func() {
			if r := recover(); r != nil {
				fmt.Fprintf(os.Stderr, "[PANIC] processDelayBuffer (timer) para conta %d: %v\n", accountID, r)
			}
		}()
		wsm.processDelayBuffer(accountID, wsConn)
	})
	buf.mu.Unlock()
}

func (wsm *WebSocketManager) addStopToDelayBuffer(accountID int64, order OrderData, wsConn *WebSocketConnection) {
	delaySec := wsConn.Account.NotificationDelaySeconds
	if delaySec <= 0 {
		delaySec = 2
	}
	wsm.bufferMu.Lock()
	buf := wsm.getOrCreateDelayBuffer(accountID, delaySec)
	wsm.bufferMu.Unlock()

	buf.mu.Lock()
	buf.stops[order.OrderID] = append(buf.stops[order.OrderID], order)
	sortOrderVersionsByUpdatedTime(buf.stops[order.OrderID])
	uniqueCount := len(buf.orders) + len(buf.stops) + len(buf.executions)
	if buf.timer != nil {
		buf.timer.Stop()
		buf.timer = nil
	}
	if uniqueCount >= delayBufferMaxUniqueItems {
		buf.mu.Unlock()
		go wsm.processDelayBuffer(accountID, wsConn)
		return
	}
	buf.timer = time.AfterFunc(time.Duration(delaySec)*time.Second, func() {
		defer func() {
			if r := recover(); r != nil {
				fmt.Fprintf(os.Stderr, "[PANIC] processDelayBuffer (timer) para conta %d: %v\n", accountID, r)
			}
		}()
		wsm.processDelayBuffer(accountID, wsConn)
	})
	buf.mu.Unlock()
}

func (wsm *WebSocketManager) addExecutionToDelayBuffer(accountID int64, exec ExecutionData, wsConn *WebSocketConnection) {
	delaySec := wsConn.Account.NotificationDelaySeconds
	if delaySec <= 0 {
		delaySec = 2
	}
	wsm.bufferMu.Lock()
	buf := wsm.getOrCreateDelayBuffer(accountID, delaySec)
	wsm.bufferMu.Unlock()

	buf.mu.Lock()
	buf.executions = append(buf.executions, exec)
	uniqueCount := len(buf.orders) + len(buf.stops) + len(buf.executions)
	if buf.timer != nil {
		buf.timer.Stop()
		buf.timer = nil
	}
	if uniqueCount >= delayBufferMaxUniqueItems {
		buf.mu.Unlock()
		go wsm.processDelayBuffer(accountID, wsConn)
		return
	}
	buf.timer = time.AfterFunc(time.Duration(delaySec)*time.Second, func() {
		defer func() {
			if r := recover(); r != nil {
				fmt.Fprintf(os.Stderr, "[PANIC] processDelayBuffer (timer) para conta %d: %v\n", accountID, r)
			}
		}()
		wsm.processDelayBuffer(accountID, wsConn)
	})
	buf.mu.Unlock()
}

// processDelayBuffer processa o buffer de delay (cópia, reset, depois regras 1-10). Deve ser chamado com buffer já liberado.
func (wsm *WebSocketManager) processDelayBuffer(accountID int64, wsConn *WebSocketConnection) {
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(os.Stderr, "[PANIC] processDelayBuffer para conta %d: %v\n", accountID, r)
		}
	}()

	wsm.mu.RLock()
	conn, exists := wsm.connections[accountID]
	if !exists || !conn.Running {
		wsm.mu.RUnlock()
		return
	}
	wsConn = conn
	wsm.mu.RUnlock()

	wsm.bufferMu.Lock()
	buf, exists := wsm.delayBuffers[accountID]
	if !exists {
		wsm.bufferMu.Unlock()
		return
	}
	buf.mu.Lock()
	// 1. Cópia e reset
	ordersCopy := make(map[string][]OrderData)
	for k, v := range buf.orders {
		vers := make([]OrderData, len(v))
		copy(vers, v)
		ordersCopy[k] = vers
	}
	stopsCopy := make(map[string][]OrderData)
	for k, v := range buf.stops {
		vers := make([]OrderData, len(v))
		copy(vers, v)
		stopsCopy[k] = vers
	}
	executionsCopy := make([]ExecutionData, len(buf.executions))
	copy(executionsCopy, buf.executions)
	buf.orders = make(map[string][]OrderData)
	buf.stops = make(map[string][]OrderData)
	buf.executions = nil
	if buf.timer != nil {
		buf.timer.Stop()
		buf.timer = nil
	}
	buf.mu.Unlock()
	wsm.bufferMu.Unlock()

	// Regra 1: ordens preparadas + movedOrderIDs + movedOrderPrices (para formatOrderMovedMessage no delay buffer)
	var preparedOrders []OrderData
	movedOrderIDs := make(map[string]bool)
	movedOrderPrices := make(map[string]struct{ Old, New float64 })
	for _, versions := range ordersCopy {
		sortOrderVersionsByUpdatedTime(versions)

		oldest, newest := versions[0], versions[len(versions)-1]

		existingOrderJSON, _ := wsm.accountManager.GetOrder(oldest.OrderID)
		var existingOrder OrderData
		hasExistingOrder := false
		if existingOrderJSON != "" {
			if json.Unmarshal([]byte(existingOrderJSON), &existingOrder) == nil {
				hasExistingOrder = true
			}
		}

		if oldest.OrderStatus == "New" && newest.OrderStatus == "Cancelled" {
			if hasExistingOrder {
				// caso onde foi cancelado mas antes moveu a ordem por algum motivo, notificar a ordem movida e o cancelamento
				prevOrder := versions[len(versions)-2]
				if getDisplayPrice(existingOrder) != getDisplayPrice(prevOrder) {
					if o, errO := strconv.ParseFloat(getDisplayPrice(existingOrder), 64); errO == nil {
						if n, errN := strconv.ParseFloat(getDisplayPrice(prevOrder), 64); errN == nil {
							movedOrderIDs[prevOrder.OrderID] = true
							movedOrderPrices[prevOrder.OrderID] = struct{ Old, New float64 }{o, n}
							preparedOrders = append(preparedOrders, prevOrder)
						}
					}
				}
				preparedOrders = append(preparedOrders, newest)
				continue
			} else {
				continue
			}
		}

		// Processar abertura de ordem ou cancelamento
		// Verificar se é Limit executada rapidamente (até 3 segundos entre criação e atualização)
		// Verificar se a ordem Limit foi movida para outro preço
		if newest.OrderType == "Limit" && (newest.OrderStatus == "Filled" || newest.OrderStatus == "PartiallyFilled") {
			isLimitExecutedQuickly := false
			isLimitMoved := false

			createdTime, err1 := strconv.ParseInt(newest.CreatedTime, 10, 64)
			updatedTime, err2 := strconv.ParseInt(newest.UpdatedTime, 10, 64)
			if err1 == nil && err2 == nil {
				timeDiff := updatedTime - createdTime
				if timeDiff >= 0 && timeDiff <= 3000 { // Diferença de até 3 segundos (3000ms)
					isLimitExecutedQuickly = true
				}
			}

			if hasExistingOrder {
				oldPriceStr := getDisplayPrice(existingOrder)
				newPriceStr := getDisplayPrice(newest)
				if oldPriceStr != newPriceStr {
					isLimitMoved = true
					movedOrderIDs[newest.OrderID] = true
					if o, errO := strconv.ParseFloat(oldPriceStr, 64); errO == nil {
						if n, errN := strconv.ParseFloat(newPriceStr, 64); errN == nil {
							movedOrderPrices[newest.OrderID] = struct{ Old, New float64 }{o, n}
						}
					}
				}
			}

			if isLimitExecutedQuickly || isLimitMoved {
				preparedOrders = append(preparedOrders, newest)
			}

			continue
		}

		if oldest.OrderStatus == "New" && newest.OrderStatus == "New" {
			if hasExistingOrder && getDisplayPrice(existingOrder) != getDisplayPrice(newest) {
				movedOrderIDs[newest.OrderID] = true
				if o, errO := strconv.ParseFloat(getDisplayPrice(existingOrder), 64); errO == nil {
					if n, errN := strconv.ParseFloat(getDisplayPrice(newest), 64); errN == nil {
						movedOrderPrices[newest.OrderID] = struct{ Old, New float64 }{o, n}
					}
				}
			} else if !hasExistingOrder && getDisplayPrice(oldest) != getDisplayPrice(newest) {
				movedOrderIDs[newest.OrderID] = true
			}
		}

		preparedOrders = append(preparedOrders, newest)
	}

	// Regra 2: stops preparados + stopMovedPrices (para formatStopMovedMessage no delay buffer)
	var preparedStops []OrderData
	stopMovedPrices := make(map[string]struct{ Old, New float64 })
	for _, versions := range stopsCopy {
		sortOrderVersionsByUpdatedTime(versions)
		oldest, newest := versions[0], versions[len(versions)-1]

		existingStopOrderJSON, _ := wsm.accountManager.GetOrder(oldest.OrderID)
		var existingStopOrder OrderData
		hasExistingStopOrder := false
		if existingStopOrderJSON != "" {
			if json.Unmarshal([]byte(existingStopOrderJSON), &existingStopOrder) == nil {
				hasExistingStopOrder = true
			}
		}

		if oldest.OrderStatus == "Untriggered" && newest.OrderStatus == "Deactivated" {
			if hasExistingStopOrder {
				prevStop := versions[len(versions)-2]
				if existingStopOrder.TriggerPrice != prevStop.TriggerPrice {
					if o, errO := strconv.ParseFloat(existingStopOrder.TriggerPrice, 64); errO == nil {
						if n, errN := strconv.ParseFloat(prevStop.TriggerPrice, 64); errN == nil {
							stopMovedPrices[prevStop.OrderID] = struct{ Old, New float64 }{o, n}
							preparedStops = append(preparedStops, prevStop)
						}
					}
				}
				preparedStops = append(preparedStops, newest)
				continue
			} else {
				continue
			}
		}

		// Várias versões todas Untriggered:
		// - se já existe no banco e trigger não mudou, ignora atualização redundante
		// - se trigger mudou, trata como stop movido
		if oldest.OrderStatus == "Untriggered" && newest.OrderStatus == "Untriggered" && hasExistingStopOrder {
			if existingStopOrder.TriggerPrice == newest.TriggerPrice {
				continue
			}
			if o, errO := strconv.ParseFloat(existingStopOrder.TriggerPrice, 64); errO == nil {
				if n, errN := strconv.ParseFloat(newest.TriggerPrice, 64); errN == nil {
					stopMovedPrices[newest.OrderID] = struct{ Old, New float64 }{o, n}
				}
			}
		}
		preparedStops = append(preparedStops, newest)
	}

	// Regra 4: lista de notificações de ordens (ordenar por updatedTime, agrupar por 2s createdTime)
	sort.Slice(preparedOrders, func(i, j int) bool {
		ti, _ := strconv.ParseInt(preparedOrders[i].UpdatedTime, 10, 64)
		tj, _ := strconv.ParseInt(preparedOrders[j].UpdatedTime, 10, 64)
		return ti < tj
	})
	var orderNotifications []delayNotificationItem
	for i := 0; i < len(preparedOrders); {
		order := preparedOrders[i]
		orderUpdatedTime, _ := strconv.ParseInt(order.UpdatedTime, 10, 64)
		orderCreatedTime, _ := strconv.ParseInt(order.CreatedTime, 10, 64)

		if order.OrderStatus == "Cancelled" {
			orderNotifications = append(orderNotifications, delayNotificationItem{
				UpdatedTime:      orderUpdatedTime,
				NotificationType: "cancelled_order",
				Data:             []OrderData{order},
			})
			i++
			continue
		}

		if movedOrderIDs[order.OrderID] {
			item := delayNotificationItem{UpdatedTime: orderUpdatedTime, Data: []OrderData{order}}
			if prices, ok := movedOrderPrices[order.OrderID]; ok {
				item.NotificationType = "order_moved"
				item.OldPrice = prices.Old
				item.NewPrice = prices.New
			} else {
				item.NotificationType = "simple_order"
			}
			orderNotifications = append(orderNotifications, item)
			i++
			continue
		}

		// Tentar agrupar com ordens seguintes (mesmo Symbol, ReduceOnly, Side, OrderType e createdTime dentro de 2s)
		group := []OrderData{order}
		minUpdated := orderUpdatedTime
		j := i + 1
		for j < len(preparedOrders) {
			next := preparedOrders[j]
			if next.OrderStatus == "Cancelled" || movedOrderIDs[next.OrderID] {
				break
			}
			orderReduce := ""
			if order.ReduceOnly {
				orderReduce = "Reduce"
			}
			nextReduce := ""
			if next.ReduceOnly {
				nextReduce = "Reduce"
			}
			orderKey := fmt.Sprintf("%s_%s_%s_%s", order.Symbol, orderReduce, order.Side, order.OrderType)
			nextKey := fmt.Sprintf("%s_%s_%s_%s", next.Symbol, nextReduce, next.Side, next.OrderType)
			if nextKey != orderKey {
				break
			}
			nextCreated, _ := strconv.ParseInt(next.CreatedTime, 10, 64)
			if nextCreated < orderCreatedTime || nextCreated > orderCreatedTime+orderGroupCreatedTimeWindowMs {
				// fora da janela 2s a partir da primeira do grupo
				break
			}
			group = append(group, next)
			nu, _ := strconv.ParseInt(next.UpdatedTime, 10, 64)
			if nu < minUpdated {
				minUpdated = nu
			}
			j++
		}

		if len(group) == 1 {
			orderNotifications = append(orderNotifications, delayNotificationItem{
				UpdatedTime:      orderUpdatedTime,
				NotificationType: "simple_order",
				Data:             group,
			})
		} else {
			orderNotifications = append(orderNotifications, delayNotificationItem{
				UpdatedTime:      minUpdated,
				NotificationType: "orders_group",
				Data:             group,
			})
		}
		i = j
	}

	// Regra 5: adicionar stops à lista (ignorar triggerPrice 0)
	for _, stop := range preparedStops {
		triggerPrice, _ := strconv.ParseFloat(stop.TriggerPrice, 64)
		if triggerPrice == 0 {
			continue
		}
		uTime, _ := strconv.ParseInt(stop.UpdatedTime, 10, 64)
		if stop.OrderStatus == "Deactivated" {
			orderNotifications = append(orderNotifications, delayNotificationItem{
				UpdatedTime:      uTime,
				NotificationType: "deactivated_stop",
				Data:             []OrderData{stop},
			})
		} else if prices, ok := stopMovedPrices[stop.OrderID]; ok {
			item := delayNotificationItem{
				UpdatedTime:      uTime,
				NotificationType: "stop_moved",
				Data:             []OrderData{stop},
			}

			item.OldPrice = prices.Old
			item.NewPrice = prices.New
			
			orderNotifications = append(orderNotifications, item)
		} else {
			orderNotifications = append(orderNotifications, delayNotificationItem{
				UpdatedTime:      uTime,
				NotificationType: "untriggered_stop",
				Data:             []OrderData{stop},
			})
		}
	}

	// Regra 6: ordenar lista por updatedTime
	sort.Slice(orderNotifications, func(i, j int) bool {
		return orderNotifications[i].UpdatedTime < orderNotifications[j].UpdatedTime
	})

	// Regra 7: agrupar cancelled_order consecutivos
	for i := 0; i < len(orderNotifications); i++ {
		if orderNotifications[i].NotificationType != "cancelled_order" || len(orderNotifications[i].Data) == 0 {
			continue
		}
		merged := orderNotifications[i].Data
		for j := i + 1; j < len(orderNotifications) && orderNotifications[j].NotificationType == "cancelled_order"; j++ {
			merged = append(merged, orderNotifications[j].Data...)
			orderNotifications[j].Data = nil
		}
		orderNotifications[i].Data = merged
	}

	// Atualizar banco: ordens e stops
	for _, item := range orderNotifications {
		for _, o := range item.Data {
			orderJSON, _ := json.Marshal(o)
			if item.NotificationType == "cancelled_order" || item.NotificationType == "deactivated_stop" {
				_ = wsm.accountManager.DeleteOrder(o.OrderID)
			} else if item.NotificationType == "untriggered_stop" || item.NotificationType == "simple_order" || item.NotificationType == "orders_group" || item.NotificationType == "order_moved" || item.NotificationType == "stop_moved" {
				if o.OrderStatus != "Filled" && o.OrderStatus != "PartiallyFilled" {
					_ = wsm.accountManager.SaveOrder(o.OrderID, accountID, string(orderJSON))
				} else {
					_ = wsm.accountManager.DeleteOrder(o.OrderID)
				}
			}
		}
	}

	// Regra 8 e 9: montar texto e enviar uma mensagem
	// Buscar última wallet da conta para exibir % da ordem em relação ao saldo da moeda
	var lastWallet *WalletData
	sinceWallet := time.Now().Add(-7 * 24 * time.Hour)
	if walletRows, err := wsm.db.GetWalletSnapshotsUpdatedSince(accountID, sinceWallet); err == nil && len(walletRows) > 0 {
		lastWallet = mergeWalletSnapshotRows(walletRows)
	}
	oneWayMode := true
	if wsConn.Account != nil {
		oneWayMode = wsConn.Account.OneWayMode
	}
	var parts []string
	for _, item := range orderNotifications {
		if len(item.Data) == 0 {
			continue
		}
		switch item.NotificationType {
		case "orders_group", "simple_order":
			parts = append(parts, formatOrderGroupMessage(lastWallet, item.Data, oneWayMode))
		case "order_moved":
			parts = append(parts, formatOrderMovedMessage(item.Data[0], item.OldPrice, item.NewPrice, lastWallet, oneWayMode))
		case "cancelled_order":
			var toNotify []OrderData
			for _, o := range item.Data {
				if hasValidDisplayPrice(o) {
					toNotify = append(toNotify, o)
				}
			}
			if len(toNotify) > 0 {
				parts = append(parts, formatCancelMessage(toNotify, oneWayMode))
			}
		case "untriggered_stop":
			parts = append(parts, formatStopOrderMessage(item.Data[0], lastWallet, oneWayMode))
		case "stop_moved":
			parts = append(parts, formatStopMovedMessage(item.Data[0], item.OldPrice, item.NewPrice, lastWallet, oneWayMode))
		case "deactivated_stop":
			parts = append(parts, formatStopCancellationMessage(item.Data[0], oneWayMode))
		}
	}
	if len(parts) > 0 {
		messageText := strings.Join(parts, "\n\n")
		wsm.sendNotificationWithType(wsConn, messageText, true, false)
	}

	// Regra 10: execuções (delay para notificação de ordens chegar ao Discord antes)
	if len(executionsCopy) > 0 {
		time.Sleep(2 * time.Second)
		wsm.flushExecutions(wsConn, executionsCopy)
	}
}

func (wsm *WebSocketManager) handleExecutionMessage(wsConn *WebSocketConnection, execMsg BybitExecutionMessage) {
	// Capturar panics
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(os.Stderr, "[PANIC] handleExecutionMessage para conta %d: %v\n", wsConn.AccountID, r)
			func() {
				defer func() {
					if r2 := recover(); r2 != nil {
						fmt.Fprintf(os.Stderr, "ERRO ao tentar logar panic: %v\n", r2)
					}
				}()
				logger, _ := getLogger(wsConn.AccountID, wsConn.Account.Name)
				if logger != nil {
					logger.Log("PANIC em handleExecutionMessage: %v", r)
				}
			}()
		}
	}()

	logger, _ := getLogger(wsConn.AccountID, wsConn.Account.Name)

	if logger != nil {
		logger.Log("[DEBUG] Mensagem de execution recebida! Total de execuções: %d", len(execMsg.Data))
	}

	for _, execData := range execMsg.Data {
		// Processar apenas execuções inverse
		if execData.Category != "inverse" {
			if logger != nil {
				logger.Log("[DEBUG] Execução ignorada - não é inverse (category: %s)", execData.Category)
			}
			continue
		}

		// Processar apenas execuções do tipo Trade
		if execData.ExecType != "Trade" {
			if logger != nil {
				logger.Log("[DEBUG] Execução ignorada - não é Trade (execType: %s)", execData.ExecType)
			}
			continue
		}

		if logger != nil {
			jsonData, _ := json.Marshal(execData)

			logger.Log("[DEBUG] Processando execução - Symbol: %s, Side: %s, ExecPrice: %s | JSON: %s",
				execData.Symbol, execData.Side, execData.ExecPrice, string(jsonData))
		}

		// Adicionar ao buffer de execution (inicia/reseta timer de 15 minutos)
		wsm.addWalletNotificationToBuffer(wsConn.AccountID, wsConn)

		wsm.addExecutionToDelayBuffer(wsConn.AccountID, execData, wsConn)

	}
}

func (wsm *WebSocketManager) handlePositionMessage(wsConn *WebSocketConnection, posMsg BybitPositionMessage) {
	// Capturar panics
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(os.Stderr, "[PANIC] handlePositionMessage para conta %d: %v\n", wsConn.AccountID, r)
			func() {
				defer func() {
					if r2 := recover(); r2 != nil {
						fmt.Fprintf(os.Stderr, "ERRO ao tentar logar panic: %v\n", r2)
					}
				}()
				logger, _ := getLogger(wsConn.AccountID, wsConn.Account.Name)
				if logger != nil {
					logger.Log("PANIC em handlePositionMessage: %v", r)
				}
			}()
		}
	}()

	logger, _ := getLogger(wsConn.AccountID, wsConn.Account.Name)

	if logger != nil {
		logger.Log("[DEBUG] Mensagem de position recebida! Total de posições: %d", len(posMsg.Data))
	}

	oneWayMode, err := wsm.accountManager.GetOneWayMode(wsConn.AccountID)
	if err != nil {
		oneWayMode = true
	}

	// Processar apenas posições inverse
	for _, posData := range posMsg.Data {
		if posData.Category != "inverse" {
			if logger != nil {
				logger.Log("[DEBUG] Posição ignorada - não é inverse (category: %s)", posData.Category)
			}
			continue
		}

		size, parseErr := strconv.ParseFloat(posData.Size, 64)
		if parseErr != nil {
			size = 0
		}
		size = math.Abs(size)
		posData.Size = strconv.FormatFloat(size, 'f', -1, 64)

		// Persistir última mensagem de position no banco (logo após validar)
		messageType := "position"
		hasMarginMode := false
		if !oneWayMode && (posData.Side == "Buy" || posData.Side == "Sell") {
			messageType = "position" + posData.Side
			switch posData.MarginMode {
			case "cross":
				messageType += "Cross"
				hasMarginMode = true
			case "isolated":
				messageType += "Isolated"
				hasMarginMode = true
			}
		}

		// Posição fechada: remove snapshot em vez de gravar size=0
		if size <= 0 {
			if err := wsm.db.DeleteLastMessageSnapshot(wsConn.AccountID, messageType, posData.Symbol); err != nil && logger != nil {
				logger.Log("Erro ao remover snapshot de position fechada: %v", err)
			}
			continue
		}

		if jsonData, err := json.Marshal(posData); err == nil {
			if err := wsm.db.SaveLastMessageSnapshot(wsConn.AccountID, messageType, posData.Symbol, string(jsonData)); err != nil && logger != nil {
				logger.Log("Erro ao salvar snapshot de position no banco: %v", err)
			}
		}

		// OKX tipado (cross/isolated): remove só o legado sem margem do mesmo side+símbolo.
		// Cross e Isolated convivem; Bybit (sem MarginMode) não entra aqui.
		if hasMarginMode && (posData.Side == "Buy" || posData.Side == "Sell") {
			legacyType := "position" + posData.Side
			if err := wsm.db.DeleteLastMessageSnapshot(wsConn.AccountID, legacyType, posData.Symbol); err != nil && logger != nil {
				logger.Log("Erro ao remover snapshot legado %s: %v", legacyType, err)
			}
		}
	}
}

func (wsm *WebSocketManager) handleWalletMessage(wsConn *WebSocketConnection, walletMsg BybitWalletMessage) {
	// Capturar panics
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(os.Stderr, "[PANIC] handleWalletMessage para conta %d: %v\n", wsConn.AccountID, r)
			func() {
				defer func() {
					if r2 := recover(); r2 != nil {
						fmt.Fprintf(os.Stderr, "ERRO ao tentar logar panic: %v\n", r2)
					}
				}()
				logger, _ := getLogger(wsConn.AccountID, wsConn.Account.Name)
				if logger != nil {
					logger.Log("PANIC em handleWalletMessage: %v", r)
				}
			}()
		}
	}()

	logger, _ := getLogger(wsConn.AccountID, wsConn.Account.Name)

	if logger != nil {
		logger.Log("[DEBUG] Mensagem de wallet recebida! Total de wallets: %d", len(walletMsg.Data))
	}

	// Processar apenas wallets UNIFIED
	for _, walletData := range walletMsg.Data {
		if walletData.AccountType != "UNIFIED" {
			if logger != nil {
				logger.Log("[DEBUG] Wallet ignorado - não é UNIFIED (accountType: %s)", walletData.AccountType)
			}
			continue
		}

		// Persistir última mensagem de wallet no banco: uma linha por Coin (logo após validar)
		for _, coin := range walletData.Coin {
			walletCopy := walletData
			walletCopy.Coin = []CoinBalance{coin}
			if jsonData, err := json.Marshal(walletCopy); err == nil {
				if err := wsm.db.SaveLastMessageSnapshot(wsConn.AccountID, "wallet", coin.Coin, string(jsonData)); err != nil && logger != nil {
					logger.Log("Erro ao salvar snapshot de wallet no banco: %v", err)
				}
			}
		}

		// Agendar notificação Google Sheets em 2 minutos (dados lidos do banco na hora)
		if wsConn.Account.WebhookURLGoogleSheets != "" && wsConn.Account.SheetURLGoogleSheets != "" {
			wsm.resetSheetsTimer(wsConn.AccountID, wsConn)
		}
	}
}

func (wsm *WebSocketManager) addWalletNotificationToBuffer(accountID int64, wsConn *WebSocketConnection) {
	wsm.bufferMu.Lock()
	buffer, exists := wsm.walletNotificationBuffers[accountID]
	if !exists {
		buffer = &WalletNotification{accountID: accountID}
		wsm.walletNotificationBuffers[accountID] = buffer
	}
	wsm.bufferMu.Unlock()

	buffer.mu.Lock()
	defer buffer.mu.Unlock()

	if buffer.discordTimer != nil {
		buffer.discordTimer.Stop()
	}
	buffer.discordTimer = time.AfterFunc(15*time.Minute, func() {
		defer func() {
			if r := recover(); r != nil {
				fmt.Fprintf(os.Stderr, "[PANIC] processWalletNotification (timer) para conta %d: %v\n", accountID, r)
			}
		}()
		wsm.processWalletNotification(accountID, wsConn)
	})
	logger, _ := getLogger(accountID, wsConn.Account.Name)
	if logger != nil {
		logger.Log("[DEBUG] Execução recebida, iniciando/resetando timer de 15 minutos para Discord")
	}
}

func (wsm *WebSocketManager) resetSheetsTimer(accountID int64, wsConn *WebSocketConnection) {
	wsm.bufferMu.Lock()
	buffer, exists := wsm.walletNotificationBuffers[accountID]
	if !exists {
		buffer = &WalletNotification{accountID: accountID}
		wsm.walletNotificationBuffers[accountID] = buffer
	}
	wsm.bufferMu.Unlock()

	buffer.mu.Lock()
	defer buffer.mu.Unlock()

	if buffer.sheetsTimer != nil {
		buffer.sheetsTimer.Stop()
	}
	buffer.sheetsTimer = time.AfterFunc(2*time.Minute, func() {
		defer func() {
			if r := recover(); r != nil {
				fmt.Fprintf(os.Stderr, "[PANIC] processSheetsNotification (timer) para conta %d: %v\n", accountID, r)
			}
		}()
		wsm.processSheetsNotification(accountID)
	})
}

// mergeWalletSnapshotRows usa a linha mais recente (primeira) como base e junta as Coin das demais.
// As linhas devem vir ordenadas por updated_at DESC.
func mergeWalletSnapshotRows(rows []WalletSnapshotRow) *WalletData {
	if len(rows) == 0 {
		return nil
	}
	var base WalletData
	if err := json.Unmarshal([]byte(rows[0].Message), &base); err != nil {
		return nil
	}
	hasSymbol := func(w *WalletData, symbol string) bool {
		for _, c := range w.Coin {
			if c.Coin == symbol {
				return true
			}
		}
		return false
	}
	for i := 1; i < len(rows); i++ {
		var w WalletData
		if err := json.Unmarshal([]byte(rows[i].Message), &w); err != nil || len(w.Coin) == 0 {
			continue
		}
		c := w.Coin[0]
		if !hasSymbol(&base, c.Coin) {
			base.Coin = append(base.Coin, c)
		}
	}
	return &base
}

func (wsm *WebSocketManager) getPositionSnapshotTypes(accountID int64) []string {
	oneWayMode, err := wsm.accountManager.GetOneWayMode(accountID)
	if err != nil || oneWayMode {
		return []string{"position"}
	}
	return []string{
		"positionBuy", "positionSell", // legado (sem MarginMode)
		"positionBuyCross", "positionBuyIsolated",
		"positionSellCross", "positionSellIsolated",
	}
}

func buildPositionsBySymbol(positionRows []PositionSnapshotRow) map[string][]*PositionData {
	raw := make(map[string][]*PositionData)
	for _, row := range positionRows {
		var pos PositionData
		if err := json.Unmarshal([]byte(row.Message), &pos); err != nil {
			continue
		}
		size, err := strconv.ParseFloat(pos.Size, 64)
		if err != nil {
			size = 0
		}
		size = math.Abs(size)
		if size <= 0 {
			continue
		}
		pos.Size = strconv.FormatFloat(size, 'f', -1, 64)
		symbol := row.Symbol
		if symbol == "" {
			symbol = pos.Symbol
		}
		raw[symbol] = append(raw[symbol], &pos)
	}

	// Se o símbolo já tem snapshot tipado (cross/isolated), ignora legado sem MarginMode.
	// Bybit (só Buy/Sell sem margem) mantém todas as posições.
	positions := make(map[string][]*PositionData, len(raw))
	for symbol, list := range raw {
		hasMargin := false
		for _, p := range list {
			if p.MarginMode == "cross" || p.MarginMode == "isolated" {
				hasMargin = true
				break
			}
		}
		if !hasMargin {
			positions[symbol] = list
			continue
		}
		filtered := make([]*PositionData, 0, len(list))
		for _, p := range list {
			if p.MarginMode == "cross" || p.MarginMode == "isolated" {
				filtered = append(filtered, p)
			}
		}
		if len(filtered) > 0 {
			positions[symbol] = filtered
		}
	}
	return positions
}

func calculatePositionValuesByMode(positions []*PositionData, totalEquityCoin float64, oneWayMode bool) (longUSD, protecaoUSD, expostoUSD float64) {
	if len(positions) == 0 {
		return 0, 0, totalEquityCoin
	}

	if oneWayMode {
		size, err := strconv.ParseFloat(positions[0].Size, 64)
		if err != nil {
			size = 0
		}
		if positions[0].Side == "Sell" {
			protecaoUSD = size
			longUSD = 0
		} else {
			protecaoUSD = 0
			longUSD = size
		}
		expostoUSD = totalEquityCoin - size
		if expostoUSD < 0 {
			expostoUSD = 0
		}
		return
	}

	for _, position := range positions {
		size, err := strconv.ParseFloat(position.Size, 64)
		if err != nil {
			size = 0
		}
		if position.Side == "Sell" {
			protecaoUSD += size
		} else if position.Side == "Buy" {
			longUSD += size
		}
	}
	expostoUSD = totalEquityCoin - protecaoUSD - longUSD
	if expostoUSD < 0 {
		expostoUSD = 0
	}
	return
}

// positionsHaveMarginMode indica se alguma position tem cross/isolated (OKX hedge).
func positionsHaveMarginMode(positions []*PositionData) bool {
	for _, p := range positions {
		if p != nil && (p.MarginMode == "cross" || p.MarginMode == "isolated") {
			return true
		}
	}
	return false
}

// splitPositionValuesByMargin separa long/proteção por cross e isolated.
func splitPositionValuesByMargin(positions []*PositionData) (longCross, longIsolated, protCross, protIsolated float64) {
	for _, position := range positions {
		if position == nil {
			continue
		}
		size, err := strconv.ParseFloat(position.Size, 64)
		if err != nil {
			size = 0
		}
		switch position.MarginMode {
		case "cross":
			if position.Side == "Sell" {
				protCross += size
			} else if position.Side == "Buy" {
				longCross += size
			}
		case "isolated":
			if position.Side == "Sell" {
				protIsolated += size
			} else if position.Side == "Buy" {
				longIsolated += size
			}
		}
	}
	return
}

// formatMarginUSD formata valores cross/isolated para Discord.
// Ambos zero → "$0 USD (cross e isolated)"; zero de um lado não é exibido.
func formatMarginUSD(cross, isolated float64) string {
	if cross <= 0 && isolated <= 0 {
		return "$0 USD (cross e isolated)"
	}
	var parts []string
	if cross > 0 {
		parts = append(parts, fmt.Sprintf("$%s USD (cross)", formatPriceCoin(cross)))
	}
	if isolated > 0 {
		parts = append(parts, fmt.Sprintf("$%s USD (isolated)", formatPriceCoin(isolated)))
	}
	return strings.Join(parts, " e ")
}

// formatMarginPct formata % cross/isolated sobre equity.
func formatMarginPct(crossUSD, isolatedUSD, equity float64) string {
	if crossUSD <= 0 && isolatedUSD <= 0 {
		return "0% (cross e isolated)"
	}
	var parts []string
	if crossUSD > 0 {
		pct := 0.0
		if equity > 0 {
			pct = (crossUSD / equity) * 100
		}
		parts = append(parts, fmt.Sprintf("%s%% (cross)", formatPriceCoin(pct)))
	}
	if isolatedUSD > 0 {
		pct := 0.0
		if equity > 0 {
			pct = (isolatedUSD / equity) * 100
		}
		parts = append(parts, fmt.Sprintf("%s%% (isolated)", formatPriceCoin(pct)))
	}
	return strings.Join(parts, " e ")
}

// calcPercentExposicaoTotal: ((total + long - short) / total) * 100.
func calcPercentExposicaoTotal(longUSD, shortUSD, totalEquity float64) float64 {
	if totalEquity <= 0 {
		return 0
	}
	return ((totalEquity + longUSD - shortUSD) / totalEquity) * 100
}

// formatExposicaoTotalPct formata o % de exposição líquida; com breakdown anexa (cross)/(isolated).
func formatExposicaoTotalPct(pct float64, useMarginFmt bool, crossUSD, isolatedUSD float64) string {
	pctStr := formatPriceCoin(pct) + "%"
	if !useMarginFmt {
		return pctStr
	}
	hasCross := crossUSD > 0
	hasIsolated := isolatedUSD > 0
	if hasCross && !hasIsolated {
		return pctStr + " (cross)"
	}
	if hasIsolated && !hasCross {
		return pctStr + " (isolated)"
	}
	if hasCross && hasIsolated {
		return pctStr + " (cross e isolated)"
	}
	return pctStr
}

// marginModeSuffix retorna " (cross)" / " (isolated)" ou "" se vazio.
func marginModeSuffix(mode string) string {
	if mode == "cross" || mode == "isolated" {
		return " (" + mode + ")"
	}
	return ""
}

// commonMarginMode retorna o MarginMode comum a todas as ordens, ou "" se misturado/vazio.
func commonMarginMode(orders []OrderData) string {
	if len(orders) == 0 {
		return ""
	}
	mode := orders[0].MarginMode
	if mode != "cross" && mode != "isolated" {
		return ""
	}
	for _, o := range orders[1:] {
		if o.MarginMode != mode {
			return ""
		}
	}
	return mode
}

func (wsm *WebSocketManager) processWalletNotification(accountID int64, wsConn *WebSocketConnection) {
	wsm.processWalletNotificationSince(accountID, wsConn, time.Now().Add(-17*time.Minute))
}

// ResendWalletNotification reenvia a notificação de carteira usando os snapshots atuais do banco.
// Exige conta monitorada (conexão ativa) para reutilizar webhook/config da conexão.
func (wsm *WebSocketManager) ResendWalletNotification(accountID int64) error {
	wsm.mu.RLock()
	conn, exists := wsm.connections[accountID]
	running := exists && conn != nil && conn.Running
	wsm.mu.RUnlock()
	if !running {
		return fmt.Errorf("conta não está sendo monitorada")
	}

	// Lookback amplo: usa o último snapshot de wallet disponível, não só os 17 minutos.
	sinceWallet := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	walletRows, err := wsm.db.GetWalletSnapshotsUpdatedSince(accountID, sinceWallet)
	if err != nil {
		return fmt.Errorf("erro ao buscar snapshots de wallet: %w", err)
	}
	if len(walletRows) == 0 {
		return fmt.Errorf("nenhum snapshot de wallet encontrado no banco")
	}

	wsm.processWalletNotificationSince(accountID, conn, sinceWallet)
	return nil
}

func (wsm *WebSocketManager) processWalletNotificationSince(accountID int64, wsConn *WebSocketConnection, sinceWallet time.Time) {
	// Capturar panics
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(os.Stderr, "[PANIC] processWalletNotification para conta %d: %v\n", accountID, r)
			func() {
				defer func() {
					if r2 := recover(); r2 != nil {
						fmt.Fprintf(os.Stderr, "ERRO ao tentar logar panic: %v\n", r2)
					}
				}()
				logger, _ := getLogger(accountID, wsConn.Account.Name)
				if logger != nil {
					logger.Log("PANIC em processWalletNotification: %v", r)
				}
			}()
		}
	}()

	// Verificar se a conexão ainda está ativa
	wsm.mu.RLock()
	conn, exists := wsm.connections[accountID]
	if !exists || !conn.Running {
		wsm.mu.RUnlock()
		return
	}
	activeConn := conn
	wsm.mu.RUnlock()

	wsConn = activeConn

	walletRows, err := wsm.db.GetWalletSnapshotsUpdatedSince(accountID, sinceWallet)
	if err != nil || len(walletRows) == 0 {
		return
	}

	lastWallet := mergeWalletSnapshotRows(walletRows)
	if lastWallet == nil {
		return
	}

	positionTypes := wsm.getPositionSnapshotTypes(accountID)
	oneWayMode := len(positionTypes) == 1 && positionTypes[0] == "position"
	positionRows, err := wsm.db.GetPositionSnapshotsByTypes(accountID, positionTypes)
	if err != nil {
		return
	}
	positionsBySymbol := buildPositionsBySymbol(positionRows)

	// Obter valor total da carteira do wallet
	totalEquity, err := strconv.ParseFloat(lastWallet.TotalEquity, 64)
	if err != nil {
		// Fallback para totalWalletBalance
		totalEquity, err = strconv.ParseFloat(lastWallet.TotalWalletBalance, 64)
		if err != nil {
			// Não foi possível obter valor da carteira - não processar
			return
		}
	}

	// Calcular valores por moeda e preparar mensagens
	var totalProtecaoUSD float64
	var totalLongUSD float64
	var totalProtCross, totalProtIsolated float64
	var totalLongCross, totalLongIsolated float64
	var anyMarginBreakdown bool
	var coinMessages []string // Mensagens por moeda para usar no else se necessário
	var totalValidPositions int = 0

	// Iterar moedas da carteira (não só símbolos com posição).
	for _, coinBalance := range lastWallet.Coin {
		coin := coinBalance.Coin
		totalEquityPerCoin, err := strconv.ParseFloat(coinBalance.UsdValue, 64)
		if err != nil || totalEquityPerCoin < 10 {
			continue
		}

		var symbolPositions []*PositionData
		var symbols []string
		for symbol, list := range positionsBySymbol {
			if symbolToCoin(symbol) != coin {
				continue
			}
			symbolPositions = append(symbolPositions, list...)
			symbols = append(symbols, symbol)
		}
		displaySymbol := coin + "USD"
		if len(symbols) == 1 {
			displaySymbol = symbols[0]
		} else if len(symbols) > 1 {
			displaySymbol = strings.Join(symbols, "/")
		}

		totalValidPositions++

		longPosUSD, protecaoPosUSD, _ := calculatePositionValuesByMode(symbolPositions, totalEquityPerCoin, oneWayMode)
		totalProtecaoUSD += protecaoPosUSD
		totalLongUSD += longPosUSD

		useMarginFmt := positionsHaveMarginMode(symbolPositions)
		var longCross, longIsolated, protCross, protIsolated float64
		if useMarginFmt {
			anyMarginBreakdown = true
			longCross, longIsolated, protCross, protIsolated = splitPositionValuesByMargin(symbolPositions)
			totalProtCross += protCross
			totalProtIsolated += protIsolated
			totalLongCross += longCross
			totalLongIsolated += longIsolated
		}

		var percentProtegidaPos float64 = 0.0
		if protecaoPosUSD > 0 && totalEquityPerCoin > 0 {
			percentProtegidaPos = (protecaoPosUSD / totalEquityPerCoin) * 100
		}

		var percentLongadaPos float64 = 0.0
		if longPosUSD > 0 && totalEquityPerCoin > 0 {
			percentLongadaPos = (longPosUSD / totalEquityPerCoin) * 100
		}

		var coinMsgParts []string
		coinMsgParts = append(coinMsgParts, fmt.Sprintf("📌 %s (%s):", coin, displaySymbol))
		coinMsgParts = append(coinMsgParts, fmt.Sprintf("  💰 Total: $%s USD", formatPriceCoin(totalEquityPerCoin)))
		if useMarginFmt {
			coinMsgParts = append(coinMsgParts, fmt.Sprintf("  🛡️ Protegido: %s", formatMarginUSD(protCross, protIsolated)))
		} else {
			coinMsgParts = append(coinMsgParts, fmt.Sprintf("  🛡️ Protegido: $%s USD", formatPriceCoin(protecaoPosUSD)))
		}
		if longPosUSD > 0 {
			if useMarginFmt {
				coinMsgParts = append(coinMsgParts, fmt.Sprintf("  📈 Posição Long: %s", formatMarginUSD(longCross, longIsolated)))
			} else {
				coinMsgParts = append(coinMsgParts, fmt.Sprintf("  📈 Posição Long: $%s USD", formatPriceCoin(longPosUSD)))
			}
		}
		if useMarginFmt {
			coinMsgParts = append(coinMsgParts, fmt.Sprintf("  📈 %% Protegida: %s", formatMarginPct(protCross, protIsolated, totalEquityPerCoin)))
		} else {
			coinMsgParts = append(coinMsgParts, fmt.Sprintf("  📈 %% Protegida: %s%%", formatPriceCoin(percentProtegidaPos)))
		}
		if longPosUSD > 0 {
			if useMarginFmt {
				coinMsgParts = append(coinMsgParts, fmt.Sprintf("  📊 %% Longada: %s", formatMarginPct(longCross, longIsolated, totalEquityPerCoin)))
			} else {
				coinMsgParts = append(coinMsgParts, fmt.Sprintf("  📊 %% Longada: %s%%", formatPriceCoin(percentLongadaPos)))
			}
		}
		percentExposicaoPos := calcPercentExposicaoTotal(longPosUSD, protecaoPosUSD, totalEquityPerCoin)
		coinMsgParts = append(coinMsgParts, fmt.Sprintf("  ⚠️ %% Exposição Total (Delta): %s",
			formatExposicaoTotalPct(percentExposicaoPos, useMarginFmt, protCross+longCross, protIsolated+longIsolated)))
		coinMsgParts = append(coinMsgParts, "")
		coinMessages = append(coinMessages, strings.Join(coinMsgParts, "\n"))
	}

	// Construir mensagem
	var messageParts []string

	for _, coinMsg := range coinMessages {
		messageParts = append(messageParts, coinMsg)
	}

	// retornar o resumo geral da carteira apenas se tiver mais de uma posição válida ou nenhuma posição válida
	if totalValidPositions != 1 {
		messageParts = append(messageParts, "📊 Resumo Geral:")
		messageParts = append(messageParts, fmt.Sprintf("  💰 Carteira Total: $%s USD", formatPriceCoin(totalEquity)))
		if anyMarginBreakdown {
			messageParts = append(messageParts, fmt.Sprintf("  🛡️ Proteção Total: %s", formatMarginUSD(totalProtCross, totalProtIsolated)))
		} else {
			messageParts = append(messageParts, fmt.Sprintf("  🛡️ Proteção Total: $%s USD", formatPriceCoin(totalProtecaoUSD)))
		}
		if totalLongUSD > 0 {
			if anyMarginBreakdown {
				messageParts = append(messageParts, fmt.Sprintf("  📈 Long Total: %s", formatMarginUSD(totalLongCross, totalLongIsolated)))
			} else {
				messageParts = append(messageParts, fmt.Sprintf("  📈 Long Total: $%s USD", formatPriceCoin(totalLongUSD)))
			}
		}

		if anyMarginBreakdown {
			messageParts = append(messageParts, fmt.Sprintf("  📈 %% Protegida: %s", formatMarginPct(totalProtCross, totalProtIsolated, totalEquity)))
		} else {
			var percentProtegidaGeral float64
			if totalEquity > 0 {
				percentProtegidaGeral = (totalProtecaoUSD / totalEquity) * 100
			}
			messageParts = append(messageParts, fmt.Sprintf("  📈 %% Protegida: %s%%", formatPriceCoin(percentProtegidaGeral)))
		}

		if totalLongUSD > 0 {
			if anyMarginBreakdown {
				messageParts = append(messageParts, fmt.Sprintf("  📊 %% Longada: %s", formatMarginPct(totalLongCross, totalLongIsolated, totalEquity)))
			} else {
				var percentLongadaGeral float64
				if totalEquity > 0 {
					percentLongadaGeral = (totalLongUSD / totalEquity) * 100
				}
				messageParts = append(messageParts, fmt.Sprintf("  📊 %% Longada: %s%%", formatPriceCoin(percentLongadaGeral)))
			}
		}
		percentExposicaoGeral := calcPercentExposicaoTotal(totalLongUSD, totalProtecaoUSD, totalEquity)
		messageParts = append(messageParts, fmt.Sprintf("  ⚠️ %% Exposição Total (Delta): %s",
			formatExposicaoTotalPct(percentExposicaoGeral, anyMarginBreakdown, totalProtCross+totalLongCross, totalProtIsolated+totalLongIsolated)))
	}

	messageText := strings.Join(messageParts, "\n")

	// Enviar notificação (carteira)
	wsm.sendNotificationWithType(wsConn, messageText, false, true)
	logger, _ := getLogger(accountID, wsConn.Account.Name)
	if logger != nil {
		logger.Log("[DEBUG] Notificação de posição enviada após 15 minutos sem execuções")
	}
}

func (wsm *WebSocketManager) processSheetsNotification(accountID int64) {
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(os.Stderr, "[PANIC] processSheetsNotification para conta %d: %v\n", accountID, r)
		}
	}()

	wsm.mu.RLock()
	conn, exists := wsm.connections[accountID]
	if !exists || !conn.Running {
		wsm.mu.RUnlock()
		return
	}
	wsConn := conn
	wsm.mu.RUnlock()

	if wsConn.Account.WebhookURLGoogleSheets == "" || wsConn.Account.SheetURLGoogleSheets == "" {
		return
	}

	sinceWallet := time.Now().Add(-3 * time.Minute)
	walletRows, err := wsm.db.GetWalletSnapshotsUpdatedSince(accountID, sinceWallet)
	if err != nil || len(walletRows) == 0 {
		return
	}

	lastWallet := mergeWalletSnapshotRows(walletRows)
	if lastWallet == nil {
		return
	}

	positionTypes := wsm.getPositionSnapshotTypes(accountID)
	oneWayMode := len(positionTypes) == 1 && positionTypes[0] == "position"
	positionRows, err := wsm.db.GetPositionSnapshotsByTypes(accountID, positionTypes)
	if err != nil {
		return
	}
	positionsBySymbol := buildPositionsBySymbol(positionRows)

	logger, _ := getLogger(accountID, wsConn.Account.Name)
	now := getBrasiliaTime()
	dateTimeStr := now.Format("02/01/2006 15:04")
	headers := []string{"data", "moeda", "total_moeda", "total_dolar", "total_protegido", "total_exposto", "total_long"}

	var webhookPayloads []struct {
		coin    string
		columns []interface{}
		headers []string
	}

	for _, coinBalance := range lastWallet.Coin {
		coin := coinBalance.Coin
		var coinPositions []*PositionData
		for posSymbol, posList := range positionsBySymbol {
			posCoin := posSymbol
			if strings.HasSuffix(posSymbol, "USD") {
				posCoin = posSymbol[:len(posSymbol)-3]
			} else if strings.HasSuffix(posSymbol, "USDT") {
				posCoin = posSymbol[:len(posSymbol)-4]
			} else if strings.HasSuffix(posSymbol, "USDC") {
				posCoin = posSymbol[:len(posSymbol)-4]
			}
			if posCoin == coin {
				coinPositions = append(coinPositions, posList...)
			}
		}

		equity, _ := strconv.ParseFloat(coinBalance.Equity, 64)
		usdValue, _ := strconv.ParseFloat(coinBalance.UsdValue, 64)
		longUSD, protecaoUSD, expostoUSD := calculatePositionValuesByMode(coinPositions, usdValue, oneWayMode)

		columns := []interface{}{
			dateTimeStr,
			coinBalance.Coin,
			equity,
			usdValue,
			protecaoUSD,
			expostoUSD,
			longUSD,
		}
		webhookPayloads = append(webhookPayloads, struct {
			coin    string
			columns []interface{}
			headers []string
		}{coin: coinBalance.Coin, columns: columns, headers: headers})
	}

	// Enviar webhooks em goroutine para não bloquear a thread principal
	webhookURL := wsConn.Account.WebhookURLGoogleSheets
	sheetURL := wsConn.Account.SheetURLGoogleSheets
	go func() {
		for _, p := range webhookPayloads {
			if err := sendGoogleSheetsWebhook(wsConn.AccountID, webhookURL, sheetURL, p.coin, p.columns, p.headers); err != nil {
				if logger != nil {
					logger.Log("Erro ao enviar webhook do Google Sheets para %s: %v", p.coin, err)
				}
			}
		}
	}()
}

// formatExecTimeToBrasilia converte timestamp em ms (string) para data no formato Brasil "DD/MM/YYYY HH:MM". Se inválido, usa time.Now() em Brasília.
func formatExecTimeToBrasilia(execTimeMs string) string {
	ms, err := strconv.ParseInt(execTimeMs, 10, 64)
	if err != nil {
		return getBrasiliaTime().Format("02/01/2006 15:04")
	}
	t := time.UnixMilli(ms)
	if loc, err := time.LoadLocation("America/Sao_Paulo"); err == nil {
		return t.In(loc).Format("02/01/2006 15:04")
	}
	brasiliaOffset := -3 * 60 * 60
	brasiliaTZ := time.FixedZone("BRT", brasiliaOffset)
	return t.In(brasiliaTZ).Format("02/01/2006 15:04")
}

// formatQtyCoin formata quantidade/valor em moeda sem notação científica e sem casas decimais fixas (remove zeros à direita).
func formatQtyCoin(v float64) string {
	s := fmt.Sprintf("%.15f", v)
	s = strings.TrimRight(s, "0")
	s = strings.TrimRight(s, ".")
	return s
}

// formatPriceCoin formata preço em moeda sem notação científica e sem casas decimais fixas (remove zeros à direita).
func formatPriceCoin(v float64) string {
	s := fmt.Sprintf("%.2f", v)
	s = strings.TrimRight(s, "0")
	s = strings.TrimRight(s, ".")
	return s
}

// symbolToCoin extrai a moeda do símbolo (ex: BTCUSD -> BTC).
func symbolToCoin(symbol string) string {
	if strings.HasSuffix(symbol, "USD") {
		return symbol[:len(symbol)-3]
	}
	if strings.HasSuffix(symbol, "USDT") || strings.HasSuffix(symbol, "USDC") {
		return symbol[:len(symbol)-4]
	}
	return symbol
}

// isStopExecution indica se a execução veio de stop/TP/SL/trailing.
func isStopExecution(e ExecutionData) bool {
	switch e.CreateType {
	case "CreateByStopOrder", "CreateByStopLoss", "CreateByTakeProfit",
		"CreateByPartialStopLoss", "CreateByPartialTakeProfit",
		"CreateByTrailingStop", "CreateByTrailingProfit":
		return true
	}
	return false
}

// filterExecutionsByMode aplica o modo de notificação de execuções da conta.
func filterExecutionsByMode(executions []ExecutionData, mode string) []ExecutionData {
	mode = normalizeExecutionNotificationMode(mode)
	if mode == ExecutionNotifyOff {
		return nil
	}
	if mode == ExecutionNotifyAll {
		return executions
	}
	var out []ExecutionData
	for _, e := range executions {
		isStop := isStopExecution(e)
		if mode == ExecutionNotifyStops && isStop {
			out = append(out, e)
		} else if mode == ExecutionNotifyOrders && !isStop {
			out = append(out, e)
		}
	}
	return out
}

// collapseExecutionsByOrderID consolida fills do mesmo orderId no período.
// OKX (cumulativo): fica só com o último push. Bybit: soma qty e calcula VWAP.
func collapseExecutionsByOrderID(executions []ExecutionData, platform string) []ExecutionData {
	if len(executions) <= 1 {
		return executions
	}

	orderKeys := make([]string, 0)
	groups := make(map[string][]ExecutionData)
	for i, e := range executions {
		key := e.OrderID
		if key == "" {
			key = fmt.Sprintf("__anon_%d", i)
		}
		if _, ok := groups[key]; !ok {
			orderKeys = append(orderKeys, key)
		}
		groups[key] = append(groups[key], e)
	}

	out := make([]ExecutionData, 0, len(orderKeys))
	for _, key := range orderKeys {
		list := groups[key]
		if len(list) == 1 {
			out = append(out, list[0])
			continue
		}
		if platform == "okx" {
			out = append(out, list[len(list)-1])
			continue
		}
		var totalQty, weighted float64
		merged := list[len(list)-1]
		for _, e := range list {
			q, _ := strconv.ParseFloat(e.ExecQty, 64)
			p, _ := strconv.ParseFloat(e.ExecPrice, 64)
			totalQty += q
			weighted += q * p
		}
		avgPrice := 0.0
		if totalQty > 0 {
			avgPrice = weighted / totalQty
		}
		merged.ExecQty = strconv.FormatFloat(totalQty, 'f', -1, 64)
		merged.ExecPrice = strconv.FormatFloat(avgPrice, 'f', -1, 64)
		if avgPrice != 0 {
			merged.ExecValue = strconv.FormatFloat(totalQty/avgPrice, 'f', 8, 64)
		}
		out = append(out, merged)
	}
	return out
}

// flushExecutions envia a lista de execuções para Discord e Google Sheets. Usado por processDelayBuffer.
func (wsm *WebSocketManager) flushExecutions(wsConn *WebSocketConnection, executions []ExecutionData) {
	if len(executions) == 0 {
		return
	}

	mode := ExecutionNotifyAll
	platform := ""
	if wsConn.Account != nil {
		mode = wsConn.Account.ExecutionNotificationMode
		platform = wsConn.Account.Platform
	}
	executions = filterExecutionsByMode(executions, mode)
	executions = collapseExecutionsByOrderID(executions, platform)
	if len(executions) == 0 {
		return
	}

	logger, _ := getLogger(wsConn.AccountID, wsConn.Account.Name)

	oneWayMode := true
	if wsConn.Account != nil {
		oneWayMode = wsConn.Account.OneWayMode
	}

	if wsConn.Account.WebhookURLExecutions != "" {
		var parts []string
		for _, e := range executions {
			coin := symbolToCoin(e.Symbol)
			price, _ := strconv.ParseFloat(e.ExecPrice, 64)
			qtyUsd, _ := strconv.ParseFloat(e.ExecQty, 64)
			reducePrefix := ""
			if e.ReduceOnly {
				reducePrefix = "Reduce "
			}
			stopText := ""
			if isStopExecution(e) {
				stopText = "Stop "
			}
			modeText := ""
			if e.MarginMode == "cross" || e.MarginMode == "isolated" {
				modeText = " | Mode: " + e.MarginMode
			}
			intentSuffix := hedgeIntentSuffix(e.Side, e.ReduceOnly, oneWayMode)
			// Mesma ordem das stops: Stop Reduce Side OrderType
			parts = append(parts, fmt.Sprintf("%s - %s %s%s%s %s | Preço: %s | USD: %s%s%s",
				formatExecTimeToBrasilia(e.ExecTime), coin, stopText, reducePrefix, e.Side, e.OrderType, formatPriceCoin(price), formatPriceCoin(qtyUsd), modeText, intentSuffix))
		}
		messageText := strings.Join(parts, "\n")
		go wsm.sendExecutionNotification(wsConn, messageText)
	}

	if wsConn.Account.WebhookURLGoogleSheets != "" && wsConn.Account.SheetURLGoogleSheetsExecutions != "" {
		byCoin := make(map[string][]ExecutionData)
		for _, e := range executions {
			coin := symbolToCoin(e.Symbol)
			byCoin[coin] = append(byCoin[coin], e)
		}
		webhookURL := wsConn.Account.WebhookURLGoogleSheets
		sheetURLExec := wsConn.Account.SheetURLGoogleSheetsExecutions
		for coin, execs := range byCoin {
			coinCopy := coin
			execsCopy := make([]ExecutionData, len(execs))
			copy(execsCopy, execs)
			go func() {
				if err := wsm.sendGoogleSheetsExecutionWebhook(wsConn.AccountID, webhookURL, sheetURLExec, coinCopy, execsCopy); err != nil && logger != nil {
					logger.Log("Erro ao enviar webhook de execuções para %s: %v", coinCopy, err)
				}
			}()
		}
	}
}

func (wsm *WebSocketManager) sendExecutionNotification(wsConn *WebSocketConnection, messageText string) {
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(os.Stderr, "[PANIC] sendExecutionNotification para conta %d: %v\n", wsConn.AccountID, r)
		}
	}()
	if wsConn.Account.WebhookURLExecutions == "" {
		return
	}
	everyoneTag := ""
	if wsConn.Account.MarkEveryoneExecution {
		everyoneTag = "@everyone "
	}

	discordMsg := fmt.Sprintf("%s🔔 Execuções\n%s", everyoneTag, messageText)
	if err := sendDiscordWebhook(wsConn.AccountID, wsConn.Account.WebhookURLExecutions, discordMsg); err != nil {
		logger, _ := getLogger(wsConn.AccountID, wsConn.Account.Name)
		if logger != nil {
			logger.Log("Erro ao enviar webhook de execuções: %v", err)
		}
	}
}

// ExecutionRow representa uma linha no payload de execuções do Google Sheets.
type ExecutionRow struct {
	Columns []interface{} `json:"columns"`
}

func (wsm *WebSocketManager) sendGoogleSheetsExecutionWebhook(accountID int64, webhookURL, sheetURLExecutions, coin string, executions []ExecutionData) error {
	if webhookURL == "" || sheetURLExecutions == "" {
		return fmt.Errorf("webhook URL ou sheet URL execuções está vazia")
	}
	sheetID, err := extractSheetID(sheetURLExecutions)
	if err != nil {
		return fmt.Errorf("erro ao extrair ID da planilha: %w", err)
	}
	headers := []string{"data", "moeda", "operação", "tipo", "preço", "total_moeda", "total_dolar", "mode"}
	var rows []ExecutionRow
	for _, e := range executions {

		stopText := ""
		if isStopExecution(e) {
			stopText = "Stop "
		}

		price, _ := strconv.ParseFloat(e.ExecPrice, 64)
		qtyUsd, _ := strconv.ParseFloat(e.ExecQty, 64)
		valCoin, _ := strconv.ParseFloat(e.ExecValue, 64)
		columns := []interface{}{
			formatExecTimeToBrasilia(e.ExecTime),
			coin,
			e.Side,
			stopText + e.OrderType,
			price,
			valCoin,
			qtyUsd,
			e.MarginMode,
		}
		rows = append(rows, ExecutionRow{Columns: columns})
	}
	payload := map[string]interface{}{
		"sheet_id": sheetID,
		"symbol":   coin + "_exec",
		"headers":  headers,
		"rows":     rows,
	}
	jsonData, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("erro ao serializar payload: %w", err)
	}
	if err := enqueueHTTPSend(accountID, HTTPSendTypeGoogleSheets, webhookURL, string(jsonData)); err != nil {
		return fmt.Errorf("erro ao enfileirar envio: %w", err)
	}
	return nil
}

func (wsm *WebSocketManager) sendNotification(wsConn *WebSocketConnection, messageText string) {
	wsm.sendNotificationWithType(wsConn, messageText, false, false)
}

func (wsm *WebSocketManager) sendNotificationWithType(wsConn *WebSocketConnection, messageText string, isOrder bool, isWallet bool) {
	// Capturar panics
	defer func() {
		if r := recover(); r != nil {
			fmt.Fprintf(os.Stderr, "[PANIC] sendNotification para conta %d: %v\n", wsConn.AccountID, r)
			func() {
				defer func() {
					if r2 := recover(); r2 != nil {
						fmt.Fprintf(os.Stderr, "ERRO ao tentar logar panic: %v\n", r2)
					}
				}()
				logger, _ := getLogger(wsConn.AccountID, wsConn.Account.Name)
				if logger != nil {
					logger.Log("PANIC em sendNotification: %v", r)
				}
			}()
		}
	}()

	logger, _ := getLogger(wsConn.AccountID, wsConn.Account.Name)
	
	alertIcon := "🔔" // Altere aqui para escolher outro ícone
	
	// Verificar se deve adicionar @everyone
	everyoneTag := ""
	if isOrder && wsConn.Account.MarkEveryoneOrder {
		everyoneTag = "@everyone "
	} else if isWallet && wsConn.Account.MarkEveryoneWallet {
		everyoneTag = "@everyone "
	}
	
	// Obter data/hora atual no horário de Brasília (funciona no Windows e Linux)
	now := getBrasiliaTime()
	timeStamp := fmt.Sprintf("🕘  %s - %s (Horário de Brasília)",
		now.Format("02/01/2006"),
		now.Format("15:04"))
	
	if wsConn.Account.WebhookURL != "" {
		// Enviar para Discord em goroutine para não bloquear o fluxo principal
		// Discord remove quebras de linha no início, então precisamos ter conteúdo antes
		accountID := wsConn.AccountID
		webhookURL := wsConn.Account.WebhookURL
		discordMsg := fmt.Sprintf("%s%s\n%s\n\n%s", everyoneTag, alertIcon, messageText, timeStamp)
		go func() {
			if err := sendDiscordWebhook(accountID, webhookURL, discordMsg); err != nil {
				if logger != nil {
					logger.Log("Erro ao enviar webhook, notificação: %s | erro: %v", messageText, err)
				}
			}
		}()
	}
	// Quando não há webhook, não fazer nada (não logar nem imprimir)
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func sendDiscordWebhook(accountID int64, webhookURL, message string) error {
	payload := map[string]string{
		"content": message,
	}

	jsonData, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	if err := enqueueHTTPSend(accountID, HTTPSendTypeDiscord, webhookURL, string(jsonData)); err != nil {
		return err
	}
	return nil
}

// isValidHTTPURL verifica se a string é uma URL http/https com host.
func isValidHTTPURL(raw string) bool {
	if raw == "" {
		return false
	}
	matched, _ := regexp.MatchString(`^https?://[^\s/$.?#].[^\s]*$`, raw)
	return matched
}

// validateDiscordWebhookURL valida se a URL é http/https válida. Vazio é válido (campo opcional no cadastro).
func validateDiscordWebhookURL(url string) bool {
	if url == "" {
		return true
	}
	return isValidHTTPURL(url)
}

// validateGoogleSheetsWebhookURL valida se a URL do webhook do Google Sheets está no formato correto
func validateGoogleSheetsWebhookURL(url string) bool {
	if url == "" {
		return true // URL vazia é válida (opcional)
	}
	// Validar formato: https://script.google.com/macros/s/.../exec
	matched, _ := regexp.MatchString(`^https://script\.google\.com/macros/s/[A-Za-z0-9_-]+/exec$`, url)
	return matched
}

// validateGoogleSheetsURL valida se a URL da planilha do Google Sheets está no formato correto
func validateGoogleSheetsURL(url string) bool {
	if url == "" {
		return true // URL vazia é válida (opcional)
	}
	// Validar formato: https://docs.google.com/spreadsheets/d/.../edit...
	matched, _ := regexp.MatchString(`^https://docs\.google\.com/spreadsheets/d/[A-Za-z0-9_-]+/`, url)
	return matched
}

// extractSheetID extrai o ID da planilha da URL do Google Sheets
func extractSheetID(sheetURL string) (string, error) {
	if sheetURL == "" {
		return "", fmt.Errorf("URL da planilha está vazia")
	}
	
	// Padrão: /spreadsheets/d/{ID}/
	re := regexp.MustCompile(`/spreadsheets/d/([A-Za-z0-9_-]+)`)
	matches := re.FindStringSubmatch(sheetURL)
	if len(matches) < 2 {
		return "", fmt.Errorf("não foi possível extrair o ID da planilha da URL: %s", sheetURL)
	}
	
	return matches[1], nil
}

// sendGoogleSheetsWebhook envia dados para o webhook do Google Sheets
func sendGoogleSheetsWebhook(accountID int64, webhookURL, sheetURL, symbol string, columns []interface{}, headers []string) error {
	if webhookURL == "" || sheetURL == "" {
		return fmt.Errorf("webhook URL ou sheet URL está vazia")
	}

	// Extrair ID da planilha
	sheetID, err := extractSheetID(sheetURL)
	if err != nil {
		return fmt.Errorf("erro ao extrair ID da planilha: %w", err)
	}

	// Montar payload
	payload := map[string]interface{}{
		"sheet_id": sheetID,
		"symbol":   symbol,
		"columns":  columns,
	}

	// Adicionar headers apenas se fornecido
	if len(headers) > 0 {
		payload["headers"] = headers
	}

	jsonData, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("erro ao serializar payload: %w", err)
	}

	if err := enqueueHTTPSend(accountID, HTTPSendTypeGoogleSheets, webhookURL, string(jsonData)); err != nil {
		return fmt.Errorf("erro ao enfileirar envio: %w", err)
	}
	return nil
}
