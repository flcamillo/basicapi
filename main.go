package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/contrib/instrumentation/github.com/aws/aws-sdk-go-v2/otelaws"
	"go.opentelemetry.io/contrib/instrumentation/runtime"
)

// Esta aplicação receberá chamadas do API Gateway para processar eventos
// de transmissão de arquivos.
// A aplicação esta instrumentada com OpenTelemetry para coletar métricas,
// traces e logs dos componentes envolidos.
// Para que a telemetria seja coletada corretamente é esperado que seja
// informado via variável de ambiente o nome do serviço OTEL_SERVICE_NAME.
// Para configurar a aplicação também são esperadas as seguintes variáveis
// de ambiente:
// - SQS_QUEUE_URL: URL da fila AWS SQS onde serão enviadas as mensagens
// validas.
// - LISTENING_PORT: Porta onde a aplicação irá escutar as requisições HTTP
// do API Gateway. O valor padrão é 9000 caso a variável de ambiente não seja
// informada.

var (
	// encerramento do OTel SDK
	otelShutdown func(ctx context.Context) error
	// URL da fila AWS SQS onde serão enviadas as mensagens
	// validas.
	sqsQueueUrl string
	// Porta onde a aplicação irá escutar as requisições HTTP
	// do API Gateway.
	listeningPort int
	// Client AWS SQS para executar operações na fila.
	sqsService SqsService
)

// Inicializa recursos essenciais da aplicação.
func init() {
	var err error
	ctx := context.Background()
	// agenda uma função para encerrar a aplicação e a telemetria caso ocorra qualquer erro
	defer func() {
		if err != nil {
			if otelShutdown != nil {
				err = otelShutdown(ctx)
				if err != nil {
					fmt.Printf("failed to shutdown OTel SDK, %s", err)
				}
			}
			os.Exit(1)
		}
	}()
	// inicializa o log padrão
	slog.SetDefault(otelslog.NewLogger(os.Getenv("OTEL_SERVICE_NAME")))
	// inicializa a telemetria
	otelShutdown, err = setupOTelSDK(context.Background())
	if err != nil {
		fmt.Printf("failed to setup OTel SDK, %s\n", err)
		return
	}
	// coleta metricas de runtime
	err = runtime.Start(runtime.WithMinimumReadMemStatsInterval(time.Second))
	if err != nil {
		slog.Error("failed to setup runtime metrics",
			slog.Any("error", err),
		)
		return
	}
	// inicializa as configurações da aplicação
	sqsQueueUrl = os.Getenv("SQS_QUEUE_URL")
	if sqsQueueUrl == "" {
		err = fmt.Errorf("SQS_QUEUE_URL environment variable is not set")
		slog.Error(err.Error())
		return
	}
	listeningPort = 9000
	if value := os.Getenv("LISTENING_PORT"); value != "" {
		n, err := strconv.Atoi(value)
		if err != nil {
			slog.Error("LISTENING_PORT value is invalid",
				slog.String("LISTENING_PORT", value),
				slog.Any("error", err),
			)
			return
		}
		listeningPort = n
	}
	// inicializa o sdk da AWS
	sdkConfig, err := config.LoadDefaultConfig(context.Background())
	if err != nil {
		slog.Error("failed to load AWS SDK config",
			slog.Any("error", err),
		)
		return
	}
	otelaws.AppendMiddlewares(&sdkConfig.APIOptions)
	sqsService = sqs.NewFromConfig(sdkConfig)
}

// Função principal.
func main() {
	// deve inicializar um context com cancelamento para receber sinais de término
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// exibe o resumo dos parametros recebidos
	slog.InfoContext(ctx, fmt.Sprintf("using sqs queue: %s", sqsQueueUrl))
	slog.InfoContext(ctx, fmt.Sprintf("using listening port: %d", listeningPort))
	// inicia o processo de consumo e processamento de mensagens
	errChan := make(chan error, 1)
	api := NewApi(&ApiConfig{
		SqsQueueUrl:   sqsQueueUrl,
		SqsService:    sqsService,
		ListeningPort: listeningPort,
	})
	wg := sync.WaitGroup{}
	wg.Go(func() {
		errChan <- api.Run(ctx)
	})
	// aguarda o sinal de término
	select {
	case <-ctx.Done():
		slog.WarnContext(ctx, "received shutdown signal")
	case err := <-errChan:
		if err != nil {
			slog.ErrorContext(ctx, "API stopped",
				slog.Any("error", err),
			)
		}
	}
	wg.Wait()
	// encerra a telemetria
	err := otelShutdown(context.Background())
	if err != nil {
		fmt.Printf("failed to shutdown OTel SDK, %s\n", err)
	}
}
