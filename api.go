package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Configurações para inicialização da API.
type ApiConfig struct {
	// URL da fila AWS SQS onde serão enviadas as mensagens
	// validas.
	SqsQueueUrl string
	// Porta onde a aplicação irá escutar as requisições HTTP
	// do API Gateway.
	ListeningPort int
	// Client AWS SQS para executar operações na fila.
	SqsService SqsService
}

// Define a estrutura para o processo responsável por receber as requisições
// HTTP e enviar as mensagens para a fila AWS SQS.
type Api struct {
	// Configuração gerais.
	config *ApiConfig
	// Tracer para criar spans de telemetria durante o processo.
	tracer trace.Tracer
	// metricas de requisições
	requestsProcessed     metric.Int64Counter
	requestsFailed        metric.Int64Counter
	requestsWaitHistogram metric.Float64Histogram
}

// Estrutura do ResponseWriter para capturar o status code das requisições.
type responseWriter struct {
	http.ResponseWriter
	statusCode  int
	wroteHeader bool
}

// Sobrescreve o método WriteHeader para capturar o status code.
func (rw *responseWriter) WriteHeader(code int) {
	if rw.wroteHeader {
		return
	}
	rw.statusCode = code
	rw.wroteHeader = true
	rw.ResponseWriter.WriteHeader(code)
}

// Sobrescreve o método Write para garantir que o status code seja capturado mesmo quando WriteHeader não é chamado explicitamente.
func (rw *responseWriter) Write(b []byte) (int, error) {
	if !rw.wroteHeader {
		rw.WriteHeader(http.StatusOK)
	}
	return rw.ResponseWriter.Write(b)
}

// Retorna uma nova instância da API, inicializando os recursos necessários para o seu funcionamento.
func NewApi(config *ApiConfig) *Api {
	api := &Api{
		tracer: otel.Tracer("Api"),
		config: config,
	}
	// configura as metricas
	meter := otel.Meter("Api.metrics")
	if counter, err := meter.Int64Counter("custom.api.requests.processed",
		metric.WithDescription("The number of requests processed by status code."),
		metric.WithUnit("{requests}")); err == nil {
		api.requestsProcessed = counter
	} else {
		panic(err)
	}
	if histogram, err := meter.Float64Histogram("custom.api.requests.wait.duration",
		metric.WithDescription("Request waiting time before being processed by worker."),
		metric.WithUnit("s")); err == nil {
		api.requestsWaitHistogram = histogram
	} else {
		panic(err)
	}
	return api
}

// Helper para adicionar metricas na rota.
func (p *Api) routeHandler(route string, h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &responseWriter{
			ResponseWriter: w,
			statusCode:     http.StatusOK,
		}
		h.ServeHTTP(rw, r)
		duration := time.Since(start)
		attrs := []attribute.KeyValue{
			attribute.String("http.method", strings.ToUpper(r.Method)),
			attribute.String("http.route", route),
			attribute.String("http.status_code", fmt.Sprintf("%d", rw.statusCode)),
		}
		p.requestsProcessed.Add(r.Context(), 1, metric.WithAttributes(attrs...))
		p.requestsWaitHistogram.Record(r.Context(), float64(duration.Milliseconds()), metric.WithAttributes(attrs...))
		slog.InfoContext(r.Context(), fmt.Sprintf("request received from {%s} method {%s} route {%s} status code {%d} duration {%.2f}s user agent {%s}", r.RemoteAddr, r.Method, route, rw.statusCode, duration.Seconds(), r.UserAgent()))
	})
}

// Inicia o processo para recepção das requisições HTTP.
func (p *Api) Run(ctx context.Context) error {
	router := http.NewServeMux()
	router.Handle("GET /health", otelhttp.NewHandler(p.routeHandler("/health", http.HandlerFunc(p.handleHealth)), ""))
	router.Handle("POST /process", otelhttp.NewHandler(p.routeHandler("/process", http.HandlerFunc(p.handlePost)), ""))
	httpServer := http.Server{
		IdleTimeout: 60 * time.Second,
		Addr:        fmt.Sprintf(":%d", p.config.ListeningPort),
		Handler:     router,
	}
	// agenda uma funcão para aguardar todos os processos terminarem
	wgServer := sync.WaitGroup{}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		httpServer.Shutdown(ctx)
		wgServer.Wait()
		slog.WarnContext(ctx, "API stopped")
	}()
	// inicia o servidor HTTP em um processo separado
	errChan := make(chan error, 1)
	wgServer.Go(func() {
		slog.InfoContext(ctx, "starting API")
		errChan <- httpServer.ListenAndServe()
	})
	// aguarda por erro ou cancelamento
	select {
	case <-ctx.Done():
		slog.InfoContext(ctx, "stopping API due to context cancellation...")
		return nil
	case err := <-errChan:
		return err
	}
}

// Processa requisições para checagem de saúde da aplicação.
func (p *Api) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("OK"))
}

// Processa requisições para envio de mensagens para a fila SQS.
func (p *Api) handlePost(w http.ResponseWriter, r *http.Request) {
	var event ApiPostEvent
	err := json.NewDecoder(r.Body).Decode(&event)
	if err != nil {
		slog.ErrorContext(r.Context(), "failed to decode request body",
			slog.Any("error", err),
		)
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	// valida o evento recebido
	if event.TransferCode == "" || event.MftCode == "" || event.Mailbox == "" || event.ProductCode == "" || event.FilePath == "" || event.FileSize <= 0 {
		slog.ErrorContext(r.Context(), "invalid request body",
			slog.Any("error", err),
		)
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	// converte o evento recebido para o formato esperado pela fila SQS e envia a mensagem
	data, err := json.Marshal(event)
	if err != nil {
		slog.ErrorContext(r.Context(), "failed to marshal event data",
			slog.Any("error", err),
		)
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}
	result, err := p.config.SqsService.SendMessage(r.Context(), &sqs.SendMessageInput{
		QueueUrl:    &p.config.SqsQueueUrl,
		MessageBody: aws.String(string(data)),
	})
	response := ApiPostResponse{
		MessageId: *result.MessageId,
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(response)
}
