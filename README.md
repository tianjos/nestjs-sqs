# @tianjos/nestjs-sqs

[![npm version](https://img.shields.io/npm/v/@tianjos/nestjs-sqs.svg)](https://www.npmjs.com/package/@tianjos/nestjs-sqs)
[![CI](https://github.com/tianjos/nestjs-sqs/actions/workflows/ci.yml/badge.svg)](https://github.com/tianjos/nestjs-sqs/actions/workflows/ci.yml)

Transport layer para consumo e produção de mensagens SQS no NestJS. Provê discovery automático de handlers via decorators, sem registro manual de consumers — o mesmo modelo mental do roteamento HTTP do NestJS.

---

## Índice

1. [Instalação e configuração](#1-instalação-e-configuração)
2. [Long Polling](#2-long-polling)
3. [Handlers](#3-handlers)
4. [Processamento em batch — `@SqsHandlerBatch`](#4-processamento-em-batch--sqshandlerbatch)
5. [Ack — confirmação de mensagens](#5-ack--confirmação-de-mensagens)
6. [Processamento longo — trade-offs e padrões](#6-processamento-longo--trade-offs-e-padrões)
7. [Validação com pipes](#7-validação-com-pipes)
8. [Exception Filters](#8-exception-filters)
9. [Observabilidade](#9-observabilidade)
10. [Integração com nestjs-cls](#10-integração-com-nestjs-cls)
11. [Concorrência](#11-concorrência)
12. [Múltiplos handlers por fila — fan-out](#12-múltiplos-handlers-por-fila--fan-out)
13. [Publicando mensagens — `SqsProducer`](#13-publicando-mensagens--sqsproducer)
14. [Comportamento de retry e DLQ](#14-comportamento-de-retry-e-dlq)
15. [Graceful Shutdown](#15-graceful-shutdown)
16. [Healthcheck](#16-healthcheck)
17. [IAM mínimo](#17-iam-mínimo)
18. [Arquitetura interna](#18-arquitetura-interna)
19. [Limitações conhecidas](#19-limitações-conhecidas)

---

## 1. Instalação e configuração

### 1.1 Instalação

```bash
npm install @tianjos/nestjs-sqs @aws-sdk/client-sqs sqs-consumer class-validator class-transformer
```

### 1.2 `tsconfig.json`

```json
{
  "compilerOptions": {
    "experimentalDecorators": true,
    "emitDecoratorMetadata": true,
    "strict": true
  }
}
```

### 1.3 `SqsModule.forRoot`

Registra a configuração global. Deve ser importado **uma única vez** no `AppModule` — sempre via `forRoot` ou `forRootAsync`, nunca como bare `SqsModule`.

```ts
// app.module.ts — síncrono (apenas para testes locais sem ConfigService)
SqsModule.forRoot({
  region: "us-east-1",
})

// app.module.ts — assíncrono com ConfigService (recomendado em produção)
SqsModule.forRootAsync({
  inject:     [ConfigService],
  useFactory: (cfg: ConfigService) => ({
    region:                   cfg.getOrThrow("AWS_REGION"),
    defaultBatchSize:          10,
    defaultVisibilityTimeout:  60,
    defaultWaitTimeSeconds:    20,
  }),
})
```

> `ConfigModule` não precisa estar listado em `imports` se já foi registrado globalmente via `ConfigModule.forRoot({ isGlobal: true, ... })` no mesmo `AppModule`.

> **Nunca importe `SqsModule` diretamente sem chamar `forRoot`/`forRootAsync`.** O bare import resulta em um módulo vazio — as filas registradas via `forFeature` não conseguirão resolver suas dependências e a aplicação falhará ao iniciar.
```

**`SqsRootOptions`**

| Campo | Tipo | Padrão | Descrição |
|---|---|---|---|
| `region` | `string` | — | Região AWS |
| `credentials` | `SqsCredentials` | omitido | Credenciais explícitas. Omitir usa o provider chain da AWS SDK (IAM role, env vars, `~/.aws/credentials`) |
| `endpoint` | `string` | omitido | Endpoint customizado. Usado para LocalStack (`http://localhost:4566`) ou VPC endpoints |
| `defaultBatchSize` | `number` | `10` | Máximo de mensagens por poll |
| `defaultVisibilityTimeout` | `number` | `60` | Segundos que a mensagem fica invisível durante o processamento. Deve ser maior que o tempo máximo de processamento |
| `defaultWaitTimeSeconds` | `number` | `20` | Tempo de long polling. Sempre use `20` — ver seção [Long Polling](#2-long-polling) |
| `observability` | `Type<SqsObservabilityService>` | — | Classe NestJS para captura de exceções não tratadas. Ver [Observabilidade](#8-observabilidade) |

**Cenários por ambiente**

| Cenário | `credentials` | `endpoint` |
|---|---|---|
| ECS com task role (produção) | omitir | omitir |
| LocalStack (desenvolvimento) | `{ accessKeyId: "test", secretAccessKey: "test" }` | `"http://localhost:4566"` |
| CI/CD sem IAM role | via secrets | omitir |
| Cross-account via STS (`sessionToken`) | com `sessionToken` | omitir |

```ts
// LocalStack — desenvolvimento local
SqsModule.forRootAsync({
  inject:     [ConfigService],
  useFactory: (cfg: ConfigService) => ({
    region:   cfg.get("AWS_REGION") ?? "us-east-1",
    endpoint: cfg.get("AWS_SQS_ENDPOINT") ?? "http://localhost:4566",
    credentials: {
      accessKeyId:     cfg.get("AWS_ACCESS_KEY_ID")     ?? "test",
      secretAccessKey: cfg.get("AWS_SECRET_ACCESS_KEY") ?? "test",
    },
  }),
})

// Cross-account — credenciais temporárias via STS AssumeRole
SqsModule.forRootAsync({
  inject:     [ConfigService],
  useFactory: (cfg: ConfigService) => ({
    region: cfg.getOrThrow("AWS_REGION"),
    credentials: {
      accessKeyId:     cfg.getOrThrow("AWS_ACCESS_KEY_ID"),
      secretAccessKey: cfg.getOrThrow("AWS_SECRET_ACCESS_KEY"),
      sessionToken:    cfg.getOrThrow("AWS_SESSION_TOKEN"),
    },
  }),
})
```

> **Nota de segurança:** nunca commite `accessKeyId` ou `secretAccessKey` no código-fonte. Em produção no ECS, prefira sempre IAM task roles — omita `credentials` completamente e deixe o AWS SDK resolver automaticamente. Use credenciais explícitas apenas em ambientes sem suporte a IAM roles (CI/CD, desenvolvimento local).

### 1.4 `SqsModule.forFeature`

Registra as filas que um módulo de domínio consome. Aceita objetos estáticos ou classes injetáveis.

#### Objeto estático

```ts
@Module({
  imports: [
    SqsModule.forFeature([
      { name: "orders-queue",        queueUrl: "https://sqs.us-east-1.amazonaws.com/..." },
      { name: "notifications-queue", queueUrl: "https://sqs.us-east-1.amazonaws.com/...", batchSize: 5 },
    ]),
  ],
  providers: [OrdersHandler],
})
export class OrdersModule {}
```

#### Classe injetável (recomendado quando há config dinâmica)

```ts
// orders.queue.ts
@Injectable()
export class OrdersQueue implements SqsQueue {
  constructor(private readonly cfg: ConfigService) {}

  get name()              { return "orders-queue"; }
  get queueUrl()          { return this.cfg.get<string>("SQS_ORDERS_URL")!; }
  get batchSize()         { return this.cfg.get<number>("SQS_ORDERS_BATCH_SIZE") ?? 10; }
  get concurrency()       { return this.cfg.get<number>("SQS_ORDERS_CONCURRENCY") ?? 3; }
  get visibilityTimeout() { return 60; }
}

// orders.module.ts
@Module({
  imports:   [SqsModule.forFeature([OrdersQueue])],
  providers: [OrdersHandler],  // OrdersQueue é auto-registrada pelo forFeature
})
export class OrdersModule {}
```

Classes passadas para `forFeature` são registradas automaticamente como providers NestJS e exportadas pelo módulo SQS — **não é necessário declará-las nos `providers` do módulo consumidor**. O `forFeature` instancia a classe, injeta suas dependências (ex.: `ConfigService`) e registra a fila no `SqsRegistry` antes do `onModuleInit` ser chamado.

> Chamar `forFeature([])` com array vazio emite um `Logger.warn` — provavelmente indica uma configuração incompleta.

**Token `SQS_FEATURE_QUEUES`**

O token `SQS_FEATURE_QUEUES` expõe apenas as filas declaradas como **objeto estático** no mesmo `forFeature`. Filas declaradas via classe são auto-registradas como providers e acessíveis diretamente pelo tipo — o token não as inclui.

```ts
// injeção de filas estáticas via token
constructor(@Inject(SQS_FEATURE_QUEUES) queues: SqsQueueOptions[]) {}
```

**`SqsQueueOptions` / `SqsQueue`**

| Campo | Tipo | Padrão | Descrição |
|---|---|---|---|
| `name` | `string` | — | Identificador local da fila. Referenciado no `@SqsHandler` |
| `queueUrl` | `string` | — | URL completa da fila SQS |
| `batchSize` | `number` | herda `defaultBatchSize` | Máximo de mensagens por poll |
| `visibilityTimeout` | `number` | herda `defaultVisibilityTimeout` | Deve ser maior que o tempo máximo de processamento |
| `waitTimeSeconds` | `number` | herda `defaultWaitTimeSeconds` | Tempo de long polling. Ver [Long Polling](#2-long-polling) |
| `concurrency` | `number` | sem limite | Máximo de mensagens processadas simultaneamente dentro de um batch. Ver [Concorrência](#8-concorrência) |
| `maxReceiveCount` | `number` | omitido | Threshold para warning de DLQ. Quando `ApproximateReceiveCount >= maxReceiveCount - 1`, a lib emite `logger.warn`. Deve refletir o `maxReceiveCount` configurado na redrive policy da fila SQS |

**Quando usar cada formato**

| | Objeto estático | Classe injetável |
|---|---|---|
| Config simples | ✅ | desnecessário |
| `ConfigService` / env vars | ❌ | ✅ |
| Lógica condicional (prod vs dev) | ❌ | ✅ |
| Testável via DI | ❌ | ✅ |

**Estrutura de arquivos recomendada**

```
src/
└── orders/
    ├── orders.module.ts
    ├── orders.queue.ts     ← configuração da fila do domínio
    └── orders.handler.ts   ← handlers @SqsHandler / @SqsHandlerBatch
```

---

## 2. Long Polling

### O que é

O SQS tem dois modos de polling:

- **Short polling** (`waitTimeSeconds: 0`): retorna imediatamente mesmo sem mensagens — gera chamadas vazias contínuas e custo alto
- **Long polling** (`waitTimeSeconds: 1–20`): o SQS segura a conexão aberta até uma mensagem chegar ou o timeout expirar — elimina a maioria das chamadas vazias

```
Short polling (waitTimeSeconds: 0)
  worker → ReceiveMessage → SQS: "vazio" → worker → ReceiveMessage → SQS: "vazio" → ...
  (dezenas de chamadas por minuto quando a fila está vazia)

Long polling (waitTimeSeconds: 20)
  worker → ReceiveMessage → SQS aguarda até 20s → mensagem chega → retorna
  worker → ReceiveMessage → SQS aguarda até 20s → timeout       → retorna vazio
  (no máximo 3 chamadas por minuto quando a fila está vazia)
```

### Impacto de custo

| `waitTimeSeconds` | req/min | req/mês (1 worker) | req/mês (5 workers) |
|---|---|---|---|
| `0` (short polling) | ~60 | ~2.592.000 | ~12.960.000 |
| `5` | ~12 | ~518.400 | ~2.592.000 |
| `20` (recomendado) | ~3 | ~129.600 | ~648.000 |

Com `waitTimeSeconds: 20` a redução é de ~95% em comparação ao short polling.

### Relação com graceful shutdown

Quando `app.close()` é chamado, o `consumer.stop()` só interrompe **após o `ReceiveMessage` em andamento retornar**. Com `waitTimeSeconds: 20`, isso pode adicionar até 20s ao tempo de shutdown.

```
SIGTERM recebido
     │
     ▼
consumer.stop() sinalizado
     │
     ▼
aguarda ReceiveMessage atual retornar   ← até waitTimeSeconds segundos
     │
     ▼
para de aceitar novos batches
     │
     ▼
drain de batches em andamento           ← até SQS_SHUTDOWN_TIMEOUT_MS
     │
     ▼
shutdown completo
```

Por isso o `SQS_SHUTDOWN_TIMEOUT_MS` padrão é 25s e o ECS deve ter `stopTimeout` ≥ 30s.

> **Sempre use `waitTimeSeconds: 20`.** É o valor máximo permitido pelo SQS, resulta no menor custo possível e é o padrão da lib. Não há motivo para usar um valor menor em produção.

---

## 3. Handlers

### 3.1 `@SqsHandler`

O método deve estar em um provider registrado no mesmo módulo que chama `forFeature` com a fila referenciada.

```ts
@Injectable()
export class OrdersHandler {
  constructor(private readonly ordersService: OrdersService) {}

  @SqsHandler("orders-queue")
  async handleOrder(
    @SqsPayload(new SqsValidationPipe(CreateOrderDto)) payload: CreateOrderDto,
    @SqsMessageAttributes()                            headers: Record<string, string>,
    @SqsContext()                                      ctx:     SqsExecutionContext,
    @SqsAck()                                          msg:     SqsAckRef,
  ) {
    try {
      await this.ordersService.create(payload);
      await msg.ack();
    } catch (err) {
      if (isRetryable(err)) await msg.nack();
      else                   await msg.ack(); // erro permanente → DLQ via redrive
    }
  }
}
```

### 3.2 Param decorators

| Decorator | Tipo injetado | Aceita pipes | Validação automática | Descrição |
|---|---|---|---|---|
| `@SqsPayload(...pipes)` | `unknown` (parsed JSON) | sim | sim (se tipo for classe DTO) | `JSON.parse(message.Body)` |
| `@SqsMessageAttributes(...pipes)` | `Record<string, string>` | sim | sim (se tipo for classe DTO) | `MessageAttributes` da mensagem |
| `@SqsContext()` | `SqsExecutionContext` | não | não | Contexto completo da mensagem; use `ctx.getAttributes()` para acessar atributos do sistema (ex: `ApproximateReceiveCount`) |
| `@SqsAck()` | `SqsAckRef` | não | não | Handle de confirmação manual |

Todos os params são opcionais — declare apenas os que o handler precisa.

### 3.3 Pipes por nível

Pipes podem ser declarados no handler (aplicados a todos os params) ou em cada param individualmente. A ordem de aplicação é: **pipes do handler primeiro, depois pipes do param**.

```ts
// pipe no handler — aplica em todos os params que aceitam pipes
@SqsHandler("orders-queue", new LoggingPipe())
async handle(
  @SqsPayload(new SqsValidationPipe(CreateOrderDto)) payload: CreateOrderDto,
  // LoggingPipe → SqsValidationPipe → valor final
)
```

---

## 4. Processamento em batch — `@SqsHandlerBatch`

Por padrão, `@SqsHandler` é chamado uma vez por mensagem. `@SqsHandlerBatch` entrega o batch completo ao handler em uma única chamada.

```
@SqsHandler — batch de 3 mensagens:
  dispatch(msg1) → handler(payload1, ack1)
  dispatch(msg2) → handler(payload2, ack2)   ← 3 chamadas ao handler
  dispatch(msg3) → handler(payload3, ack3)

@SqsHandlerBatch — batch de 3 mensagens:
  dispatchBatch([msg1, msg2, msg3])
    → handler([payload1, payload2, payload3], [ack1, ack2, ack3])  ← 1 chamada
```

### Param decorators batch

| Decorator | Tipo injetado | Primeiro argumento |
|---|---|---|
| `@SqsPayloads(MyDto?)` | `unknown[]` / `MyDto[]` | classe DTO = auto-valida cada item; pipe = pipe explícito; omitido = sem validação |
| `@SqsBatchMessageAttributes(MyDto?)` | `Record<string, string>[]` / `MyDto[]` | igual |
| `@SqsBatchContexts()` | `SqsExecutionContext[]` | não aceita argumentos; use `ctx.getAttributes()` em cada contexto para atributos do sistema |
| `@SqsAcks()` | `SqsAckRef[]` | não aceita argumentos |

Quando o primeiro argumento é uma **classe DTO** (não uma instância de pipe), `SqsValidationPipe` é instanciado automaticamente e aplicado sobre o array inteiro — cada elemento é validado individualmente. Quando pipes explícitos são fornecidos, a auto-validação não ocorre e os pipes assumem o controle.

### Exemplos

**Auto-validação via tipo (recomendado):**
```ts
@SqsHandlerBatch("orders-queue")
async handleOrders(
  @SqsPayloads(CreateOrderDto) payloads: CreateOrderDto[],
  @SqsAcks()                   acks:     SqsAckRef[],
) {
  await this.ordersService.bulkCreate(payloads);
  await Promise.all(acks.map((ref) => ref.ack()));
}
```

**Pipe explícito (quando precisar de transformação antes da validação):**
```ts
@SqsHandlerBatch("orders-queue")
async handleOrders(
  @SqsPayloads(new SqsValidationPipe(CreateOrderDto)) payloads: CreateOrderDto[],
  @SqsAcks()                                          acks:     SqsAckRef[],
) {
  await this.ordersService.bulkCreate(payloads);
  await Promise.all(acks.map((ref) => ref.ack()));
}
```

**Ack individual por item — falhas parciais:**
```ts
@SqsHandlerBatch("payments-queue")
async handlePayments(
  @SqsPayloads() payloads: PaymentDto[],
  @SqsAcks()     acks:     SqsAckRef[],
) {
  await Promise.allSettled(
    payloads.map(async (payload, i) => {
      try {
        await this.paymentsService.process(payload);
        await acks[i].ack();
      } catch {
        await acks[i].nack();
      }
    })
  );
}
```

### Quando usar cada abordagem

| Cenário | Usar |
|---|---|
| Processamento independente por mensagem | `@SqsHandler` |
| Bulk insert no banco | `@SqsHandlerBatch` |
| Chamada externa com suporte a batch (DynamoDB, etc) | `@SqsHandlerBatch` |
| Ack individual com falhas parciais | `@SqsHandlerBatch` |
| Ordem de processamento importa | `@SqsHandler` com `concurrency: 1` |

> Uma fila não pode ter `@SqsHandler` e `@SqsHandlerBatch` registrados ao mesmo tempo. A inicialização lançará erro descritivo se isso ocorrer.

---

## 5. Ack — confirmação de mensagens

O módulo opera com `shouldDeleteMessages: false` em todos os consumers — o `sqs-consumer` **nunca** deleta mensagens automaticamente. Todo delete é explícito via `DeleteMessageCommand`. O `SqsAckRef` encapsula esse comportamento.

### Modelo de ack manual

```
mensagem recebida
     │
     ▼
SqsAckRef criado (contém ReceiptHandle)
     │
     ├── handler resolve sem erro                     → SqsManager chama ack.ack() → DeleteMessageCommand → fila limpa ✅
     ├── handler chama msg.nack()                     → ChangeMessageVisibility(0) → retenta imediato 🔁
     ├── filter swallows (sem re-throw)               → tratado como sucesso → ack.ack() → DeleteMessageCommand ✅
     ├── SqsMessageValidationException sem filter (validação) → nack() → ChangeMessageVisibility(0) → retry → DLQ ☠️
     └── handler lança outra exceção (sem filter / filter re-throw) → ack.markFailed() → sem DeleteMessage → visibilityTimeout expira → retenta 🔁
```

### API do `SqsAckRef`

| Método | Efeito SQS | Marca como handled | Se já handled |
|---|---|---|---|
| `async ack()` | `DeleteMessageCommand` — remove a mensagem da fila | sim | Emite `"duplicate-ack"` e retorna sem enviar novo comando |
| `async nack()` | `ChangeMessageVisibility(0)` — libera para reprocessamento imediato | sim | Emite `"duplicate-ack"` e retorna sem enviar novo comando |
> **`ack()` e `nack()` são seguros após handled:** chamadas duplicadas emitem o evento `"duplicate-ack"` em vez de lançar exceção. O `SqsManager` escuta esse evento e loga um `warn` indicando possível bug no handler. Nenhum comando AWS adicional é enviado.

> **`isHandled`** é `true` após `ack()` ou `nack()` — indica que o handler tomou uma decisão final sobre o destino da mensagem.

### `SqsExecutionContext.getAck()`

O contexto expõe o `SqsAckRef` via `ctx.getAck()`, permitindo acesso dentro de exception filters:

```ts
const ctx = host.switchToRpc().getContext<SqsExecutionContext>();
const ack = ctx.getAck(); // SqsAckRef | undefined
```

### Padrões comuns

**Ack implícito (caso padrão — handler resolve sem throw):**
```ts
@SqsHandler("orders-queue")
async handle(@SqsPayload() payload: CreateOrderDto) {
  await this.service.process(payload);
  // SqsManager chama ack.ack() → DeleteMessageCommand
}
```

**Ack explícito — controle total:**
```ts
@SqsHandler("orders-queue")
async handle(@SqsPayload() payload: CreateOrderDto, @SqsAck() msg: SqsAckRef) {
  await this.service.process(payload);
  await msg.ack(); // ou msg.nack() em caso de erro retryable
}
```

**Nack em erro retryable:**
```ts
@SqsHandler("orders-queue")
async handle(@SqsPayload() payload: CreateOrderDto, @SqsAck() msg: SqsAckRef) {
  try {
    await this.service.process(payload);
  } catch (err) {
    if (isRetryable(err)) await msg.nack(); // visível imediatamente
    // erro permanente: não faz nada → visibilityTimeout expira → DLQ via redrive
  }
}
```

**Processamento longo — configure `visibilityTimeout` na fila:**

Para handlers que demoram além do timeout padrão, dimensione `visibilityTimeout` na fila para cobrir o tempo máximo de processamento:

```ts
SqsModule.forFeature([
  {
    name:              'reports-queue',
    queueUrl:          '...',
    visibilityTimeout: 300, // 5 minutos — cobre o pior caso
  },
])
```

> Dimensione com margem — recomendado 2× o tempo médio de processamento. Se o handler ultrapassar o `visibilityTimeout`, a mensagem volta à fila e pode ser processada em duplicata.

**Nack dentro de exception filter:**
```ts
@Catch(TransientDatabaseException)
export class RetryFilter implements ExceptionFilter {
  async catch(_: TransientDatabaseException, host: ArgumentsHost) {
    const ctx = host.switchToRpc().getContext<SqsExecutionContext>();
    await ctx.getAck()?.nack();
  }
}
```

### Modelo de ack — batch (`@SqsHandlerBatch`)

O comportamento do batch é **all-or-nothing por padrão**: quando o handler resolve sem lançar exceção, o `SqsManager` chama `ack.ack()` para todas as mensagens do batch que não foram tratadas manualmente.

```
batch recebido [msg1, msg2, msg3]
     │
     ▼
dispatchBatch()
     │
     ├── handler resolve (sem @SqsAcks ou sem chamar ack/nack manualmente)
     │     → SqsManager chama ack.ack() para TODAS → DeleteMessageCommand × N ✅
     │
     ├── handler chama acks[i].nack() para alguns itens
     │     → esses itens: ChangeMessageVisibility(0) → retenta 🔁
     │     → restantes: SqsManager chama ack.ack() no cleanup ✅
     │
     ├── SqsMessageValidationException (validação falhou — sem filter)
     │     → nack() para TODAS as mensagens do batch → retry → DLQ ☠️
     │
     └── outra exceção (sem filter / filter re-throw)
           → nenhuma mensagem deletada → visibilityTimeout expira → retenta 🔁
```

**Sem `@SqsAcks()` — ack implícito de todo o batch:**
```ts
@SqsHandlerBatch("orders-queue")
async handleBatch(@SqsPayloads(CreateOrderDto) payloads: CreateOrderDto[]) {
  await this.service.bulkCreate(payloads);
  // SqsManager deleta todas as mensagens ao final
}
```

**Com `@SqsAcks()` — controle individual por mensagem:**
```ts
@SqsHandlerBatch("orders-queue")
async handleBatch(
  @SqsPayloads(CreateOrderDto) payloads: CreateOrderDto[],
  @SqsAcks() acks: SqsAckRef[],
) {
  for (let i = 0; i < payloads.length; i++) {
    try {
      await this.service.process(payloads[i]);
      // ack.isHandled = false → SqsManager deleta no cleanup
    } catch {
      await acks[i].nack(); // só esse item volta à fila
    }
  }
}
```

> **Regra:** se você não declarar `@SqsAcks()`, ou declarar mas não chamar `ack()`/`nack()` em algum item, o `SqsManager` assume sucesso e deleta tudo ao resolver. Declare `@SqsAcks()` sempre que precisar de decisões individuais por mensagem.

### Por que `@SqsAcks()` é necessário para controle individual

Lançar uma exceção não deleta mensagens — o `SqsManager` só chama `ack()` quando `handlerSucceeded = true`, o que exige que o handler resolva sem throw. O problema ocorre quando você processa itens individualmente e **engole os erros com `catch`**: o handler termina normalmente, o módulo não tem como saber quais itens falharam, e deleta tudo.

```ts
// ⚠️ ERRADO — mensagens com falha são silenciosamente deletadas
@SqsHandlerBatch("orders-queue")
async handleBatch(@SqsPayloads(CreateOrderDto) payloads: CreateOrderDto[]) {
  for (const payload of payloads) {
    try {
      await this.service.process(payload);
    } catch {
      this.logger.error('failed', payload); // engole o erro — handler ainda resolve
    }
  }
  // handler resolveu → handlerSucceeded = true → SqsManager deleta TODAS
  // mensagens que falharam não vão para a DLQ — são perdidas
}
```

Se você lançar a exceção (sem catch), o comportamento muda:

| O handler lança | O que acontece com as mensagens |
|---|---|
| `SqsMessageValidationException` | `nack()` em todas → retry → DLQ |
| Qualquer outra exceção | Nenhuma deletada → `visibilityTimeout` expira → retry |
| Exceção capturada pelo `catch` interno | Handler resolve → **todas deletadas**, incluindo as que falharam |

A terceira linha é o problema. Use `@SqsAcks()` para expressar intenção por item:

```ts
// ✅ CORRETO — falhas individuais voltam à fila via nack
@SqsHandlerBatch("orders-queue")
async handleBatch(
  @SqsPayloads(CreateOrderDto) payloads: CreateOrderDto[],
  @SqsAcks() acks: SqsAckRef[],
) {
  for (let i = 0; i < payloads.length; i++) {
    try {
      await this.service.process(payloads[i]);
      // ack.isHandled = false → deletado no cleanup
    } catch {
      await acks[i].nack(); // volta à fila → retry → DLQ após maxReceiveCount
    }
  }
}
```

**Resumo:** use `@SqsAcks()` sempre que o handler processar itens individualmente com tratamento de erro por item. Omita apenas quando o processamento for atômico (ou tudo funciona, ou o handler lança e o batch inteiro retenta).

---

## 6. Processamento longo — trade-offs e padrões

### O problema fundamental

Quando o `visibilityTimeout` expira antes do handler terminar, a mensagem volta à fila e pode ser processada em duplicata — enquanto o handler original ainda executa:

```
t=0s    handler A inicia processamento
        visibilityTimeout: 60s

t=60s   visibilityTimeout expira
        mensagem volta à fila — handler A ainda está executando
             │
             ▼
        handler B inicia o mesmo processamento  ← duplicado ⚠️

t=90s   handler A conclui
        chama msg.ack()
             │
             ├── ReceiptHandle ainda válido → deleta a mensagem
             │   handler B continua rodando com estado falso ☠️
             │
             └── ReceiptHandle inválido (B já deletou) → erro na AWS
                 handler A não sabe que falhou
```

### Opção 1 — `visibilityTimeout` alto (mais simples)

Configurar o timeout para cobrir o tempo máximo de processamento esperado:

```ts
SqsModule.forFeature([
  {
    name:              'reports-queue',
    queueUrl:          '...',
    visibilityTimeout: 300, // 5 minutos — cobre o pior caso
  },
])
```

| | |
|---|---|
| ✅ | Zero complexidade no handler |
| ✅ | Sem risco de duplicação dentro do timeout |
| ❌ | Se o consumer morrer, mensagem fica invisível por até 5 minutos antes de ser reprocessada |
| ❌ | Timeout muito alto = retry lento em caso de falha real |
| ❌ | Se o processamento ultrapassar o timeout, duplicação acontece mesmo assim |

**Quando usar:** processamentos com tempo previsível e baixo risco de morte do consumer.

### Opção 2 — Idempotência no handler (mais robusto)

Aceitar que duplicação pode acontecer e garantir que o handler trata isso:

```ts
@SqsHandler('reports-queue')
async handle(@SqsPayload() payload: ReportDto, @SqsAck() msg: SqsAckRef) {
  const alreadyProcessed = await this.reportsService.exists(payload.reportId);
  if (alreadyProcessed) {
    await msg.ack(); // já processado por outra instância — descarta silenciosamente
    return;
  }

  await this.reportsService.markInProgress(payload.reportId);
  await this.reportsService.generate(payload);
  await msg.ack();
}
```

| | |
|---|---|
| ✅ | Seguro mesmo com duplicação |
| ✅ | Funciona com qualquer `visibilityTimeout` |
| ✅ | Correto em todos os cenários de falha |
| ❌ | Requer persistência de estado de idempotência |
| ❌ | Complexidade adicional no handler |
| ❌ | `markInProgress` + `generate` não são atômicos sem transação |

**Quando usar:** operações críticas onde duplicação tem consequências (pagamentos, e-mails, operações financeiras).

### Variação — Idempotência via exceção de domínio (batch com `@SqsAcks()`)

Quando o serviço de domínio já enforça unicidade (ex.: unique constraint no banco), o handler pode usar a exceção como sinal de idempotência em vez de verificar antes de processar. Isso elimina a race condition TOCTOU entre o check e a escrita:

```ts
@SqsHandlerBatch('contracts-queue')
async handle(
  @SqsPayloads(CreateContractDto) payloads: CreateContractDto[],
  @SqsAcks() acks: SqsAckRef[],
) {
  await Promise.allSettled(
    payloads.map(async (payload, i) => {
      try {
        await this.contractService.create(payload);
        await acks[i].ack();
      } catch (err) {
        if (err instanceof ConflictException) {
          // Único constraint violado = mensagem já foi processada antes
          const alreadyIssued = await this.contractService.isAlreadyIssued(payload.ccbNumber);
          if (alreadyIssued) {
            this.logger.log({ type: 'CONTRACT_CREATION_IDEMPOTENT', ccbNumber: payload.ccbNumber });
          } else {
            // Contrato existe mas em estado inesperado — ainda ack: retry nunca resolve unique constraint
            this.logger.warn({ type: 'CONTRACT_CREATION_CONFLICT_WRONG_STATUS', ccbNumber: payload.ccbNumber });
          }
          await acks[i].ack();
        } else {
          await acks[i].nack(); // erros transitórios (DB indisponível etc.) → retry
        }
      }
    }),
  );
}
```

**Regras importantes neste padrão:**

- `ConflictException` → **sempre `ack()`**, nunca `nack()`. Uma violação de unique constraint não se resolve com retry — a mensagem jamais vai processar com sucesso. Mandar para nack causa retries infinitos que vão para a DLQ.
- Outros erros → `nack()` — são erros transitórios (conexão DB, serviço downstream indisponível) que podem se resolver na próxima tentativa.
- O status check (`isAlreadyIssued`) é opcional, mas recomendado para observabilidade: permite distinguir o caso idempotente esperado de um conflito inesperado via logs estruturados.
- Use `Promise.allSettled` (não `Promise.all`) para garantir que uma falha em um item não cancela o ack dos outros itens do batch que já processaram.

| | |
|---|---|
| ✅ | Sem race condition TOCTOU entre check e escrita |
| ✅ | Banco enforça a unicidade — não há duplicação no estado persistido |
| ✅ | Por item: successo e falha independentes no mesmo batch |
| ❌ | Requer que o serviço diferencie `ConflictException` de outros erros |
| ❌ | Erros de infraestrutura podem mascarar conflitos se não tratados separadamente |

**Quando usar:** handlers de criação de entidades com unique constraint no banco, onde o serviço de domínio já lança `ConflictException` em duplicatas.

### Opção 3 — Delegar para outro sistema

O handler SQS é rápido — apenas dispara o job para um sistema projetado para processamentos longos:

```ts
@SqsHandler('reports-queue')
async handle(@SqsPayload() payload: ReportDto, @SqsAck() msg: SqsAckRef) {
  await this.jobsService.enqueue({
    type:    'generate-report',
    payload,
    timeout: 600, // 10 minutos
  });
  await msg.ack(); // confirma imediatamente
}
```

Sistemas adequados para o job longo: ECS Fargate task, AWS Step Functions, AWS Batch, ou outra fila SQS com `visibilityTimeout` alto.

| | |
|---|---|
| ✅ | Handler SQS sempre rápido — sem risco de timeout |
| ✅ | Sem duplicação |
| ✅ | Sistema de jobs tem monitoramento próprio |
| ❌ | Infraestrutura adicional |
| ❌ | Complexidade de orquestração |

**Quando usar:** processamentos que demoram minutos ou horas (geração de relatórios, transcodificação de vídeo, exportações grandes).

### Comparativo

| Abordagem | Duplicação | Retry em falha | Complexidade | Quando usar |
|---|---|---|---|---|
| `visibilityTimeout` alto | possível se ultrapassar | lenta | baixa | tempo previsível |
| Idempotência check-before | aceita e trata | normal | média | operações críticas |
| Idempotência via exceção | aceita e trata | normal | média | criação com unique constraint |
| Delegar para job | não | imediata | alta | processamentos longos |

### Recomendação geral

> Não existe solução perfeita para processamento longo em sistemas de mensageria — é um trade-off fundamental entre simplicidade, segurança e velocidade de retry.
>
> Para a maioria dos casos: **`visibilityTimeout` alto + idempotência** é o padrão mais robusto. O `visibilityTimeout` evita duplicação na maioria dos casos; a idempotência garante corretude quando a duplicação acontece.
>
> Para operações onde duplicação é inaceitável e o tempo é imprevisível: **delegue para um sistema de jobs dedicado**.

### `visibilityTimeout` máximo do SQS

O SQS permite `visibilityTimeout` de até **43.200 segundos (12 horas)**. Para processamentos muito longos, configure diretamente na fila SQS e omita `visibilityTimeout` no `forFeature` — o valor configurado na fila será usado:

```ts
SqsModule.forFeature([
  {
    name:     'reports-queue',
    queueUrl: '...',
    // visibilityTimeout omitido → usa o valor configurado na fila SQS
  },
])
```

---

## 7. Validação com pipes

### Validação automática via tipo TypeScript

Quando o parâmetro tem tipo TypeScript concreto (uma classe DTO) e **nenhum pipe** é declarado, o módulo instancia `SqsValidationPipe` automaticamente. Isso elimina boilerplate sem perder segurança de tipos.

**Antes (pipe explícito):**

```ts
@SqsHandler("orders-queue")
async handle(
  @SqsPayload(new SqsValidationPipe(CreateOrderDto)) payload: CreateOrderDto,
) {
  await this.ordersService.create(payload);
}
```

**Depois (validação automática):**

```ts
@SqsHandler("orders-queue")
async handle(
  @SqsPayload() payload: CreateOrderDto,  // SqsValidationPipe inferido automaticamente
) {
  await this.ordersService.create(payload);
}
```

**Regras de inferência:**

| Condição | Auto-valida? |
|---|---|
| Tipo é classe DTO concreta e nenhum pipe declarado | sim |
| Tipo é primitivo (`String`, `Number`, `Boolean`, `Object`, `Array`) | não |
| Tipo é `unknown` (sem anotação TypeScript) | não |
| Qualquer pipe declarado no handler ou no param | não — pipe explícito prevalece |
| Param é `@SqsContext()` ou `@SqsAck()` | não — pipes nunca são aplicados |

A inferência depende de `emitDecoratorMetadata: true` no `tsconfig.json`. Sem essa opção, `design:paramtypes` não é emitido e a auto-validação não ocorre.

### O que acontece quando a validação falha

Quando `SqsValidationPipe` (automático ou explícito) lança `SqsMessageValidationException` e nenhum `@UseFilters` captura, o módulo:

1. Loga `warn` com `message: "SQS message failed validation — requeueing for DLQ"`
2. Chama `nack()` — emite `ChangeMessageVisibility(0)`, a mensagem volta à fila imediatamente
3. `ApproximateReceiveCount` incrementa a cada ciclo
4. Após `maxReceiveCount` tentativas o SQS move a mensagem para a DLQ via redrive policy

```
payload inválido recebido
     │
     ▼
SqsValidationPipe.transform() lança SqsMessageValidationException
     │
     ▼
@UseFilters verifica handlers registrados
     │
     ├── filter encontrado → filter.catch(err, host) — filter decide ✅
     │
     └── nenhum filter captura
              │
              ▼
         logger.warn ("SQS message failed validation — requeueing for DLQ")
              │
              ▼
         nack() → ChangeMessageVisibility(0) → volta à fila imediatamente
              │
              ▼
         receiveCount incrementa → repete até maxReceiveCount
              │
              ▼
         SQS move para DLQ via redrive policy ☠️
```

> **Configure sempre uma redrive policy na fila SQS.** Sem ela, mensagens inválidas ficam retentando indefinidamente. Com `maxReceiveCount: 3`, cada mensagem inválida gera 3 `warn` logs antes de ir para a DLQ — isso é esperado e permite inspecionar o histórico de tentativas no CloudWatch.

> **`BadRequestException` lançada manualmente no handler** (não pelo pipe nem por `getPayload()`) **não** é tratada como erro de validação — cai no path genérico de erro: sem nack imediato, `visibilityTimeout` expira e a mensagem retenta. Use `SqsMessageValidationException` explicitamente quando precisar acionar o path de nack imediato a partir do handler.

### `@UseFilters` tem precedência sobre o tratamento automático

Exception filters são sempre verificados **antes** do tratamento automático de `SqsMessageValidationException`. Se um filter captura a exceção, o módulo não interfere:

```ts
@Catch(SqsMessageValidationException)
export class ValidationFilter implements ExceptionFilter {
  async catch(err: SqsMessageValidationException, host: ArgumentsHost) {
    const ctx = host.switchToRpc().getContext<SqsExecutionContext>();
    // ex.: logar detalhes adicionais, enviar para fila de auditoria customizada
    await ctx.getAck()?.ack(); // decisão explícita do filter
  }
}

@SqsHandler("orders-queue")
@UseFilters(ValidationFilter)
async handle(@SqsPayload() payload: CreateOrderDto) { ... }
```

### Batch handlers — tipo como primeiro argumento

Handlers de batch também suportam auto-validação, mas `design:paramtypes` retorna `Array` para `T[]` sem preservar o tipo do elemento. Por isso, passe o DTO como **primeiro argumento** do decorator:

```ts
@SqsHandlerBatch("orders-queue")
async handleBatch(
  @SqsPayloads(CreateOrderDto) payloads: CreateOrderDto[],
  @SqsAcks() acks: SqsAckRef[],
) { ... }
```

`SqsValidationPipe` é instanciado automaticamente e valida cada elemento do array. Para usar um pipe explícito (ex.: transformação antes da validação), passe-o como primeiro argumento — nesse caso a auto-validação não ocorre:

```ts
@SqsHandlerBatch("orders-queue")
async handleBatch(
  @SqsPayloads(new SqsValidationPipe(CreateOrderDto)) payloads: CreateOrderDto[],
  @SqsAcks() acks: SqsAckRef[],
) { ... }
```

Quando um batch handler lança `SqsMessageValidationException` (auto-validação ou pipe explícito), o tratamento automático se aplica ao batch inteiro: `nack()` é chamado para todas as mensagens do batch.

### Mensagens mal formatadas

O módulo trata body ausente, vazio ou com JSON inválido como `SqsMessageValidationException` — seguindo o mesmo fluxo de validação.

| Situação | Erro | Tratamento |
|---|---|---|
| `Body` ausente | `SqsMessageValidationException` | `warn` + `nack()` → retry → DLQ após `maxReceiveCount` |
| `Body` vazio (`""` ou só espaços) | `SqsMessageValidationException` | `warn` + `nack()` → retry → DLQ após `maxReceiveCount` |
| JSON inválido | `SqsMessageValidationException` | `warn` + `nack()` → retry → DLQ após `maxReceiveCount` |
| Schema inválido (`class-validator`) | `SqsMessageValidationException` | `warn` + `nack()` → retry → DLQ após `maxReceiveCount` |
| Válido | — | handler executa normalmente |

> Mensagens mal formatadas são **erros permanentes** — nunca vão ser processáveis independente de quantos retries aconteçam. O nack imediato garante que a mensagem percorra o ciclo de retry configurado e chegue à DLQ para inspeção. Configure uma redrive policy na fila SQS — sem ela, mensagens inválidas ficam retentando indefinidamente.

O log de body inválido segue o mesmo formato do schema inválido, com o preview dos primeiros 100 caracteres do body:

```json
{
  "level": "warn",
  "message": "SQS message failed validation — requeueing for DLQ",
  "queue": "orders-queue",
  "messageId": "abc-123",
  "receiveCount": 1,
  "error": {
    "name": "SqsMessageValidationException",
    "message": "SQS message body is not valid JSON: \"{orderId: 123, amount\"",
    "details": null
  }
}
```

### `SqsValidationPipe` — quando ainda é necessário

| Situação | Usar pipe explícito? |
|---|---|
| DTO com tipo TypeScript concreto, handler single | não — auto-validação via `design:paramtypes` |
| Handler batch com DTO conhecido | não — passe o DTO como primeiro arg: `@SqsPayloads(MyDto)` |
| Transformação antes da validação | sim — qualquer pipe explícito desativa auto-validação |
| `unknown` sem tipo TypeScript | sim — tipo não é inferível |

### Exceções do domínio SQS — `SqsMessageValidationException`

`SqsMessageValidationException` é a exceção de domínio para erros de validação de mensagens SQS. Ela é lançada automaticamente por:

- `SqsValidationPipe` quando `class-validator` encontra erros de schema
- `SqsExecutionContext.getPayload()` quando o body está ausente, vazio ou é JSON inválido

Você também pode lançá-la **manualmente no handler** para acionar o path de nack imediato (retry → DLQ):

```ts
import { SqsMessageValidationException } from "@tianjos/nestjs-sqs";

@SqsHandler("orders-queue")
async handle(
  @SqsPayload() payload: CreateOrderDto,
  @SqsAck()    msg:     SqsAckRef,
) {
  if (!isValidBusinessRule(payload)) {
    // nack imediato → retry → DLQ após maxReceiveCount
    throw new SqsMessageValidationException(
      "Order violates business rule XYZ",
      { orderId: payload.orderId },
    );
  }
  await this.ordersService.create(payload);
  await msg.ack();
}
```

O segundo argumento (`details`) é opcional e pode ser qualquer valor serializável — é incluído no log estruturado como `error.details`.

**`BadRequestException` do NestJS não é tratada como validação** — lançá-la manualmente do handler cai no path genérico de erro (sem nack imediato, `visibilityTimeout` expira e a mensagem retenta). Use `SqsMessageValidationException` quando quiser o comportamento de nack.

#### Capturando erros de validação via `@UseFilters`

`SqsMessageValidationException` pode ser capturada via `@Catch` para customizar o comportamento padrão — por exemplo, logar o payload inválido para análise antes de recolocar na fila:

```ts
import { SqsMessageValidationException } from "@tianjos/nestjs-sqs";

@Catch(SqsMessageValidationException)
export class ValidationAuditFilter implements ExceptionFilter {
  constructor(private readonly auditService: AuditService) {}

  async catch(err: SqsMessageValidationException, host: ArgumentsHost) {
    const ctx = host.switchToRpc().getContext<SqsExecutionContext>();

    // loga o payload inválido para análise
    await this.auditService.logInvalidMessage({
      queue:     ctx.queueName,
      messageId: ctx.message.MessageId,
      body:      ctx.message.Body,
      error:     err.message,
      details:   err.details,
    });

    // comportamento padrão preservado — nack() → DLQ
    await ctx.getAck().nack();
  }
}

@SqsHandler("orders-queue")
@UseFilters(ValidationAuditFilter)
async handle(
  @SqsPayload() payload: CreateOrderDto,
  @SqsAck()     msg:     SqsAckRef,
) {
  await this.ordersService.create(payload);
  await msg.ack();
}
```

`@UseFilters` tem sempre precedência sobre o tratamento automático — quando um filtro captura `SqsMessageValidationException`, o `nack()` automático da lib **não** é chamado. O filtro é responsável por chamar `ack()` ou `nack()` explicitamente.

#### Lançando `SqsMessageValidationException` manualmente

`SqsMessageValidationException` pode ser lançada diretamente no handler para qualquer erro permanente nos dados — não apenas erros de schema:

```ts
import { SqsMessageValidationException } from "@tianjos/nestjs-sqs";

@SqsHandler("orders-queue")
async handle(
  @SqsPayload() payload: CreateOrderDto,
  @SqsAck()     msg:     SqsAckRef,
) {
  // regra de negócio que torna a mensagem permanentemente inválida
  if (payload.amount <= 0) {
    throw new SqsMessageValidationException(
      "Order amount must be greater than zero",
      { orderId: payload.orderId, amount: payload.amount },
    );
  }

  await this.ordersService.create(payload);
  await msg.ack();
}
```

A lib trata automaticamente com `nack()` → DLQ — sem necessidade de `@UseFilters`.

#### Resumo de comportamentos

| Situação | Tratamento automático | `@UseFilters` necessário |
|---|---|---|
| Body vazio / inválido | ✅ nack() → DLQ | não |
| Schema inválido (class-validator) | ✅ nack() → DLQ | não |
| `SqsMessageValidationException` manual | ✅ nack() → DLQ | não |
| `BadRequestException` manual | ❌ retry normal | sim, se quiser DLQ |
| Qualquer outro erro | ❌ retry normal | sim, se quiser DLQ |

### Mapeamento de campos externos — `@Alias`

Produtores externos frequentemente publicam mensagens em `snake_case` enquanto o DTO interno usa `camelCase`. Em vez de duplicar DTOs ou aplicar transformações manuais, use `@Alias` para mapear nomes de campos na borda de entrada — antes que qualquer validação ocorra.

```ts
import { Alias } from "@tianjos/nestjs-sqs";
import { IsNumber, IsString } from "class-validator";

export class CreateOrderDto {
  @Alias("order_id")   // aceita "order_id" do payload externo, mapeia para orderId
  @IsString()
  orderId: string;

  @Alias("amount_cents", "total_cents")  // tenta "amount_cents" primeiro, depois "total_cents"
  @IsNumber()
  amountCents: number;

  @IsString()          // sem alias — usa nome camelCase diretamente
  status: string;
}
```

```ts
@SqsHandler("orders-queue")
async handle(@SqsPayload() payload: CreateOrderDto) {
  // payload.orderId, payload.amountCents, payload.status já resolvidos
  await this.ordersService.create(payload);
}
```

#### Regras de resolução

Para cada campo anotado com `@Alias`, o módulo tenta, na ordem:

1. O nome camelCase original (`orderId`) — se presente no payload, usa diretamente
2. Cada alias na ordem declarada (`"order_id"`, depois `"total_cents"`)
3. Se nenhum encontrado — campo fica `undefined` (comportamento padrão de `plainToInstance`)

Isso garante que o DTO funciona tanto com payloads externos (`order_id`) quanto internos (`orderId`), sem branching no handler.

| Cenário | Campo no payload | Resultado em `orderId` |
|---|---|---|
| Nome camelCase direto | `{ orderId: "abc" }` | `"abc"` |
| Alias mapeado | `{ order_id: "abc" }` | `"abc"` |
| Ambos presentes — camelCase tem precedência | `{ orderId: "abc", order_id: "xyz" }` | `"abc"` |
| Nenhum presente | `{}` | `undefined` |

#### Conversão implícita de tipos

`SqsValidationPipe` usa `enableImplicitConversion: true` por padrão (herança de `class-transformer`). Isso cobre os casos mais comuns de payloads externos:

| Tipo declarado | Valor recebido | Valor convertido |
|---|---|---|
| `number` | `"100"` (string) | `100` |
| `boolean` | `"true"` (string) | `true` |
| `boolean` | `1` / `0` | `true` / `false` |
| `Date` | `"2026-01-01"` (string) | `Date` |
| `string` | `123` (number) | `"123"` |

Para desabilitar as conversões implícitas — por exemplo, quando o contrato exige que o tipo seja exato:

```ts
@SqsHandler("orders-queue")
async handle(
  @SqsPayload(new SqsValidationPipe(CreateOrderDto, { enableImplicitConversion: false }))
  payload: CreateOrderDto,
) { ... }
```

#### Por que `@Transform` do class-transformer não funciona aqui

A implementação de `@Alias` usa `Reflect.defineMetadata` em vez de `@Transform` do class-transformer porque o class-transformer v0.5 **não invoca `@Transform` quando a chave decorada está ausente no objeto fonte**. Como `orderId` não existe no payload externo (só `order_id`), `@Transform` nunca seria chamado — o remapeamento nunca aconteceria.

`applyAliases()` resolve isso como etapa de pré-processamento: transforma o objeto plain **antes** de `plainToInstance`, garantindo que a chave camelCase exista antes que o class-transformer seja invocado.

---

## 8. Exception Filters

`@UseFilters` funciona igual ao HTTP. O filter recebe `ArgumentsHost` e acessa o contexto SQS via `host.switchToRpc().getContext<SqsExecutionContext>()`.

`SqsArgumentsHost.getType()` retorna `"sqs"` — útil para filters globais que precisam funcionar em múltiplos contextos.

### Fluxo de tratamento de exceções

```
handler lança exceção
     │
     ▼
SqsExceptionHandler.tryHandle(err, host, filters)
     │
     ├── filter encontrado e swallows (sem re-throw)
     │       → retorna true → ack() → DeleteMessageCommand ✅
     │
     ├── filter encontrado mas re-throw
     │       → tryHandle propaga a exceção
     │       → dispatch captura → ack.markFailed() → sem DeleteMessage → retenta 🔁
     │
     └── nenhum filter captura (tryHandle retorna false)
              │
              ▼
         SqsMessageValidationException? (validação falhou)
              │
              ├── sim → logger.warn + nack() → ChangeMessageVisibility(0) → retry → DLQ ☠️
              │
              └── não (erro de processamento)
                       │
                       ├── receiveCount === 1 → logger.warn
                       └── receiveCount > 1  → logger.error
                                │
                                ▼
                           SqsObservabilityService.captureException() (se configurado)
                                │
                                ▼
                           ack.markFailed() → sem DeleteMessage → retenta 🔁
```

### Decisão de ack por comportamento do filter

| Comportamento do filter | Efeito na mensagem |
|---|---|
| Filter swallows (retorna/resolve sem throw) | Ack — mensagem deletada |
| Filter re-throws | Sem ack — visibilityTimeout expira → retenta |
| Nenhum filter, `SqsMessageValidationException` | Nack — mensagem volta à fila, roteada para DLQ após `maxReceiveCount` |
| Nenhum filter, outra exceção | Sem ack — visibilityTimeout expira → retenta |

### Filter global (HTTP + SQS)

```ts
@Catch(AppException)
export class AppExceptionFilter implements ExceptionFilter {
  async catch(exception: AppException, host: ArgumentsHost) {
    if (host.getType() === "sqs") {
      const ctx = host.switchToRpc().getContext<SqsExecutionContext>();
      await ctx.getAck()?.nack(); // retry imediato
      return;
    }
    // tratamento HTTP...
  }
}
```

### Exemplo com múltiplos filters

```ts
@Catch(TransientDatabaseException)
export class RetryFilter implements ExceptionFilter {
  async catch(_: TransientDatabaseException, host: ArgumentsHost) {
    const ctx = host.switchToRpc().getContext<SqsExecutionContext>();
    await ctx.getAck()?.nack(); // retry imediato
  }
}

@Catch(PermanentException)
export class DeadLetterFilter implements ExceptionFilter {
  async catch(_: PermanentException, _host: ArgumentsHost) {
    // swallow → ack implícito → mensagem deletada
    // para enviar à DLQ, configure redrive policy na fila SQS
  }
}

@SqsHandler("orders-queue")
@UseFilters(RetryFilter, DeadLetterFilter)
async handleOrder(@SqsPayload() payload: CreateOrderDto) {
  await this.ordersService.create(payload);
}
```

---

## 9. Observabilidade

`SqsObservabilityService` é uma interface opcional que recebe exceções **não tratadas por nenhum filter**. É a rede de segurança para capturar erros inesperados em ferramentas como Sentry, Datadog, etc.

### Interface

```ts
export interface SqsErrorContext {
  queueName:    string;
  messageId:    string;
  receiveCount: number;
  message:      Message; // objeto Message completo do @aws-sdk/client-sqs
  handlerType:  'single' | 'batch';
}

export interface SqsObservabilityService {
  captureException(err: unknown, context: SqsErrorContext): void;
}
```

### Quando é chamado

- Handler lança exceção E nenhum filter bate (i.e., `tryHandle` retorna `false`)
- **Não** é chamado quando um filter re-throw — re-throw é decisão intencional do filter
- **Não** é chamado quando um filter swallows — swallow é tratamento bem-sucedido

### Configuração

Registre a implementação via `SqsRootOptions.observability`:

```ts
// sentry-observability.service.ts
@Injectable()
export class SentryObservabilityService implements SqsObservabilityService {
  captureException(err: unknown, ctx: SqsErrorContext): void {
    Sentry.withScope((scope) => {
      scope.setTag("queue", ctx.queueName);
      scope.setTag("handlerType", ctx.handlerType);
      scope.setExtra("messageId", ctx.messageId);
      scope.setExtra("receiveCount", ctx.receiveCount);
      Sentry.captureException(err);
    });
  }
}

// app.module.ts
SqsModule.forRoot({
  region:        "us-east-1",
  observability: SentryObservabilityService,
})

// providers do AppModule:
providers: [SentryObservabilityService]
```

> `observability` aceita uma classe NestJS (`Type<SqsObservabilityService>`). A instância é resolvida via DI — pode injetar `ConfigService`, `Logger`, etc. normalmente.

### Sem observabilidade configurada

O módulo funciona normalmente sem observabilidade. Exceções não tratadas ainda são logadas via `Logger` do NestJS — o `SqsObservabilityService` apenas adiciona captura adicional para sistemas externos.

### Logs internos de consumo

O `SqsManager` emite logs de debug em cada etapa do ciclo de vida da mensagem. Todos são nível `debug` exceto o warning de DLQ — com `LOG_LEVEL=log` em produção, nenhum deles aparece.

| Nível | `message` | Quando |
|---|---|---|
| `debug` | `"SQS batch received"` | Poll retornou mensagens — inclui `count` e `messageIds` |
| `debug` | `"SQS message acked"` | `msg.ack()` executado com sucesso |
| `debug` | `"SQS message nacked"` | `msg.nack()` executado com sucesso |
| `warn` | `"SQS message failed validation — requeueing for DLQ"` | `SqsMessageValidationException` sem filter — nack imediato, mensagem recolocada na fila; vai para DLQ após `maxReceiveCount` |
| `warn` | `"SQS ack called after message already handled"` | `ack/nack` chamado após handled — indica bug no handler |
| `warn` | `"SQS message approaching DLQ threshold"` | `receiveCount >= maxReceiveCount - 1` |

> `maxReceiveCount` na lib deve ser configurado com o mesmo valor do atributo `maxReceiveCount` da redrive policy da fila SQS para que o warning seja preciso.

### Logging estruturado

O `SqsManager` loga **objetos estruturados** — não strings formatadas — compatível com `RequestContextLogger`, `@nestjs/pino` e `@nestjs/winston`. Em produção, cada entrada é serializada como JSON no stdout e fica disponível para queries no CloudWatch Insights.

#### Formato do objeto de log

```json
{
  "level": "error",
  "timestamp": "2026-05-26T12:00:00Z",
  "context": "SqsManager",
  "message": "Unhandled SQS exception",
  "queue": "orders-queue",
  "messageId": "abc-123",
  "receiveCount": 3,
  "handlerType": "single",
  "error": {
    "name": "DatabaseException",
    "message": "Connection refused",
    "stack": "..."
  }
}
```

Campos queryáveis:

| Campo | Tipo | Descrição |
|---|---|---|
| `queue` | `string` | Nome da fila registrada no `forFeature` |
| `messageId` | `string` | `MessageId` do SQS (`"unknown"` quando ausente) |
| `receiveCount` | `number` | Número de tentativas — `1` = primeira falha |
| `handlerType` | `"single" \| "batch"` | Tipo do handler que falhou |
| `error.name` | `string` | Nome da classe de erro (ex.: `"DatabaseException"`) |
| `error.message` | `string` | Mensagem do erro |
| `error.stack` | `string` | Stack trace completo |

#### Nível de log por tentativa

| Condição | Nível | Efeito em produção |
|---|---|---|
| `receiveCount === 1` (primeira tentativa) | `warn` | Não dispara Slack — pode ser transiente |
| `receiveCount > 1` (reprocessamento) | `error` | Dispara SNS → Slack via `RequestContextLogger` |

O `receiveCount` vem do atributo SQS `ApproximateReceiveCount`. Quando ausente, assume `1`.

#### Batch handler — uma entrada por mensagem

Para `@SqsHandlerBatch`, o `SqsManager` gera **uma entrada de log por mensagem do batch** (não uma entrada para o batch inteiro). Isso mantém `messageId` como campo top-level e permite queries por mensagem individual no CloudWatch.

#### Erros de infraestrutura SQS

Os eventos `error` e `processing_error` do consumer também são logados como objetos estruturados:

```json
{ "message": "SQS infrastructure error", "queue": "orders-queue",
  "error": { "name": "TimeoutError", "message": "Network timeout" } }

{ "message": "SQS processing error", "queue": "orders-queue", "messageId": "abc-123",
  "error": { "name": "ParseError", "message": "Unexpected token" } }
```

#### Queries CloudWatch Insights

```
# erros de uma fila específica
fields @timestamp, queue, messageId, receiveCount, error.message
| filter message = "Unhandled SQS exception" and queue = "orders-queue"
| sort @timestamp desc

# mensagens persistentemente falhando
fields @timestamp, queue, messageId, receiveCount, error.name
| filter message = "Unhandled SQS exception" and receiveCount > 2
| sort receiveCount desc

# distribuição de erros por fila e tipo
stats count() as total by queue, error.name
| filter message = "Unhandled SQS exception"
| sort total desc
```

#### Falha no SqsObservabilityService

Se `captureException` lança, o erro é swallowed silenciosamente. O log do handler (`warn`/`error`) ainda é emitido normalmente — a falha na observabilidade não suprime o log nem afeta o `markFailed()` da mensagem.

---

## 10. Integração com nestjs-cls

O módulo suporta integração opcional com [`nestjs-cls`](https://papouch.dev/nestjs-cls) para propagar contexto (ex.: `requestId`) a todo o call chain da mensagem, incluindo services, repositórios e o `RequestContextLogger`.

### Configuração

```typescript
SqsModule.forRoot({
  region: 'us-east-1',
  cls: {
    enabled: true,
    correlationId: 'messageId', // padrão — estável entre retries
  },
})
```

`nestjs-cls` deve estar instalado e `ClsModule` configurado em `AppModule`. O `SqsModule` detecta o `ClsService` automaticamente via `ModuleRef` — se não estiver registrado, a integração é silenciosamente ignorada.

### Chaves definidas no contexto CLS

| Chave | Tipo | Descrição |
|---|---|---|
| `requestId` | `string` | Correlation ID (ver `correlationId` e propagação abaixo) |
| `sqsQueue` | `string` | Nome da fila (`forFeature`) |
| `sqsMessageId` | `string` | `MessageId` do SQS |
| `receiveCount` | `number` | Número da tentativa atual |
| `correlationSource` | `"propagated" \| "generated"` | Indica se o `requestId` foi propagado pelo producer ou gerado pelo consumer |
| `sqsBatchMessageIds` | `string[]` | Todos os `MessageId` do batch (apenas `@SqsHandlerBatch`) |

### `correlationId`

| Valor | Comportamento | Quando usar |
|---|---|---|
| `"messageId"` (padrão) | Usa o `MessageId` SQS como `requestId` | Rastrear retries da mesma mensagem |
| `"uuid"` | Gera um novo UUID a cada processamento | Igualar o modelo HTTP (um UUID por "request") |

### Propagação de correlação producer → consumer

Quando `SqsProducer` envia uma mensagem dentro de um contexto CLS ativo (tipicamente um request HTTP), o `requestId` corrente é automaticamente propagado como `MessageAttribute` `x-request-id`. O consumer lê esse atributo e restaura o mesmo `requestId` no contexto CLS — rastreando o fluxo HTTP → SQS em um único ID sem nenhuma configuração adicional.

```
HTTP request  ─── requestId: "abc-123" ──▶  OrdersService.placeOrder()
                                                   │
                                          producer.send("orders-queue", payload)
                                                   │ MessageAttribute: x-request-id = "abc-123"
                                                   ▼
                                          SQS ──▶  SqsManager.runInClsContext()
                                                   │ requestId = "abc-123"  (propagated)
                                                   │ correlationSource = "propagated"
                                                   ▼
                                          OrderHandler.handle(payload)
                                                   │ logs com requestId = "abc-123"
```

### Comportamento do consumer ao receber a mensagem

Antes de invocar o handler, `SqsManager.runInClsContext()` lê os `MessageAttributes` da mensagem e decide o `requestId` da seguinte forma:

**Prioridade para definição do `requestId` no consumer:**

1. `x-request-id` no `MessageAttributes` da mensagem (**propagado** pelo producer) — prevalece sempre, independentemente da configuração `correlationId`
2. `MessageId` SQS — se `correlationId: "messageId"` (padrão) e nenhum `x-request-id` foi recebido
3. UUID gerado — se `correlationId: "uuid"` e nenhum `x-request-id` foi recebido

Quando o atributo `x-request-id` está presente, a opção `correlationId` (`"messageId"` ou `"uuid"`) é **ignorada** — o valor propagado tem prioridade absoluta. Isso garante rastreabilidade end-to-end sem exigir mudança de configuração.

Após determinar o `requestId`, o consumer define as chaves CLS e emite um log de debug:

```json
{
  "level": "debug",
  "message": "SQS message context initialized",
  "queue": "orders-queue",
  "messageId": "sqs-msg-id-123",
  "correlationId": "abc-123",
  "correlationSource": "propagated"
}
```

A chave `correlationSource` no CLS indica qual caminho foi usado:

```ts
// dentro do handler
const source = this.cls.get<string>('correlationSource');
// "propagated" → requestId veio do producer (rastreio end-to-end)
// "generated"  → requestId foi gerado pelo consumer (mensagem externa / sem CLS no producer)
```

**Este comportamento requer CLS habilitado:** se `cls.enabled` for `false` ou `ClsService` não estiver no container, o consumer invoca o handler diretamente sem contexto CLS — nenhum `x-request-id` é lido, nenhum `requestId` é definido.

**Producer não sobrescreve atributo explícito:** se o caller passar `x-request-id` em `messageAttributes`, esse valor prevalece sobre o CLS.

```ts
// requestId do CLS é ignorado — custom-id prevalece
await producer.send("orders-queue", payload, {
  messageAttributes: {
    "x-request-id": { DataType: "String", StringValue: "custom-id" },
  },
});
```

### Exemplo — correlacionar logs pelo `requestId`

Com propagação ativa, o mesmo `requestId` aparece no CloudWatch tanto nas linhas HTTP quanto nas linhas SQS:

```
# rastrear fluxo completo HTTP → SQS pelo mesmo requestId
fields @timestamp, requestId, correlationSource, sqsQueue, receiveCount, level, message
| filter requestId = "abc-123"
| sort @timestamp asc
```

Filtrar apenas mensagens com correlação propagada:

```
fields @timestamp, requestId, sqsQueue, level, message
| filter correlationSource = "propagated"
| sort @timestamp asc
```

### Comportamento quando CLS não está configurado

Se `cls` for omitido em `SqsRootOptions`, ou `ClsService` não estiver no container NestJS, o handler é invocado diretamente sem nenhum contexto CLS. O comportamento é idêntico ao de sem integração.

---

## 11. Concorrência

`concurrency` controla quantas mensagens de um batch são processadas simultaneamente.

```
batchSize: 4, concurrency: 2

t=0   [msg1]──┐
t=0   [msg2]──┘  (slots 1 e 2 ocupados)
              [msg3] waiting...
              [msg4] waiting...
t=150 msg1 termina → msg3 inicia
t=200 msg2 termina → msg4 inicia
```

| `concurrency` | Comportamento | Quando usar |
|---|---|---|
| omitido | total paralelo | I/O leve, sem transações compartilhadas |
| `N > 1` | N mensagens simultâneas | connection pool limitado |
| `1` | serializado | ordem importa, processamento pesado, transações |
| `0` ou negativo | erro na inicialização | inválido |

```ts
SqsModule.forFeature([
  { name: "orders-queue",   queueUrl: "...", batchSize: 10, concurrency: 3 },
  { name: "reports-queue",  queueUrl: "...", batchSize: 5,  concurrency: 1 },
  { name: "notif-queue",    queueUrl: "..." }, // sem concurrency → total paralelo
])
```

> **Nota sobre batches consecutivos:** o `sqs-consumer` só faz o próximo `ReceiveMessage` após o `handleMessageBatch` atual resolver. Com `concurrency: 1` e `batchSize: 10`, o próximo batch só começa após todas as 10 mensagens serem processadas serialmente. Dimensione `concurrency` e `batchSize` juntos.

---

## 12. Múltiplos handlers por fila — fan-out

Dois `@SqsHandler` com o mesmo nome de fila fazem com que ambos sejam chamados para cada mensagem, em paralelo via `Promise.allSettled`. A falha de um não afeta o outro.

```ts
// auditoria + processamento de negócio na mesma mensagem
@Injectable()
export class OrdersHandler {
  @SqsHandler("orders-queue")
  async process(@SqsPayload() payload: CreateOrderDto) {
    await this.ordersService.create(payload);
  }
}

@Injectable()
export class AuditHandler {
  @SqsHandler("orders-queue")
  async audit(@SqsPayload() payload: CreateOrderDto) {
    await this.auditService.log(payload);
  }
}
```

> Fan-out não é suportado para `@SqsHandlerBatch` — dois batch handlers na mesma fila lançam erro na inicialização.

---

## 13. Publicando mensagens — `SqsProducer`

`SqsProducer` usa o mesmo `SQSClient` e `SqsRegistry` da lib — não instancia nova conexão.

```ts
@Injectable()
export class OrdersService {
  constructor(
    @InjectSqsProducer() private readonly producer: SqsProducer,
  ) {}

  async placeOrder(dto: CreateOrderDto) {
    await this.db.save(dto);
    await this.producer.send("notifications-queue", {
      type:    "ORDER_PLACED",
      orderId: dto.orderId,
    });
  }

  async importBulk(orders: CreateOrderDto[]) {
    // SQS aceita no máximo 10 mensagens por batch
    const chunks = chunk(orders, 10);
    for (const batch of chunks) {
      await this.producer.sendBatch(
        "orders-queue",
        batch.map((payload) => ({ payload })),
      );
    }
  }
}
```

### API

**`send<T>(queueName, payload, options?)`** — envia uma mensagem.

**`sendBatch<T>(queueName, messages)`** — envia até 10 mensagens. Lança erro se `messages.length > 10`.

**`SqsMessageOptions`**

| Campo | Tipo | Descrição |
|---|---|---|
| `delaySeconds` | `number` | Atraso em segundos antes da mensagem ficar visível (0–900) |
| `messageGroupId` | `string` | Obrigatório para filas FIFO |
| `messageDeduplicationId` | `string` | Deduplicação em filas FIFO |
| `messageAttributes` | `Record<string, ...>` | Atributos customizados da mensagem |

> O `payload` é sempre serializado com `JSON.stringify`. A fila referenciada deve estar registrada via `forFeature` ou `forRoot`.

### Enviando mais de 10 mensagens

O SQS aceita no máximo 10 mensagens por `sendBatch`. Para volumes maiores, divida em chunks:

```ts
// helper de chunking — sem dependências externas
function chunk<T>(array: T[], size: number): T[][] {
  const chunks: T[][] = [];
  for (let i = 0; i < array.length; i += size) {
    chunks.push(array.slice(i, i + size));
  }
  return chunks;
}

// enviando 100 mensagens em paralelo
@Injectable()
export class OrdersService {
  constructor(
    @InjectSqsProducer() private readonly producer: SqsProducer,
  ) {}

  async importBulk(orders: CreateOrderDto[]): Promise<void> {
    const batches = chunk(orders, 10);

    await Promise.all(
      batches.map((batch) =>
        this.producer.sendBatch(
          "orders-queue",
          batch.map((payload) => ({ payload })),
        ),
      ),
    );
  }
}
```

Se a ordem de processamento importa, use um loop sequencial em vez de `Promise.all` paralelo:

```ts
// sequencial — preserva ordem de envio
for (const batch of batches) {
  await this.producer.sendBatch(
    "orders-queue",
    batch.map((payload) => ({ payload })),
  );
}
```

Se algum batch falhar, use `Promise.allSettled` para continuar os demais e tratar as falhas individualmente:

```ts
const results = await Promise.allSettled(
  batches.map((batch) =>
    this.producer.sendBatch(
      "orders-queue",
      batch.map((payload) => ({ payload })),
    ),
  ),
);

const failed = results
  .map((r, i) => ({ result: r, batch: batches[i] }))
  .filter(({ result }) => result.status === "rejected");

if (failed.length > 0) {
  this.logger.error({
    message:       "Some batches failed to send",
    failedBatches: failed.length,
    totalBatches:  batches.length,
  });
  // retry, DLQ, alerta, etc
}
```

> `sendBatch` lança `Error` se receber mais de 10 mensagens — sempre faça o chunking antes de chamar. O limite de 10 é imposto pelo SQS, não pela lib.

### Propagação automática de `requestId`

Quando o `SqsProducer` é chamado dentro de um contexto CLS ativo, o `requestId` corrente é automaticamente incluído como `MessageAttribute` `x-request-id` em toda mensagem enviada — sem nenhuma configuração adicional. O consumer restaura esse valor no CLS do lado receptor (ver [seção 10 — Propagação de correlação producer → consumer](#10-integração-com-nestjs-cls)).

Para desabilitar a propagação em uma mensagem específica, passe `x-request-id` explicitamente em `messageAttributes` com o valor desejado.

---

## 14. Comportamento de retry e DLQ

**Handler single (`@SqsHandler`):**

```
mensagem chega
     │
     ├── handler resolve                                   → ack.ack() → DeleteMessageCommand → fila limpa ✅
     ├── filter swallows                                   → ack.ack() → DeleteMessageCommand → fila limpa ✅
     ├── msg.nack()                                        → ChangeMessageVisibility(0) → retenta imediato 🔁
     ├── SqsMessageValidationException sem filter (validação falhou) → nack() → ChangeMessageVisibility(0) → retry → DLQ ☠️
     ├── filter re-throws / sem filter (outra exceção)              → ack.markFailed() → visibilityTimeout expira → retenta 🔁
     └── após maxReceiveCount                                       → DLQ ☠️
```

**Handler batch (`@SqsHandlerBatch`):**

```
batch [msg1..msgN] chega
     │
     ├── handler resolve (sem @SqsAcks ou nenhum ack/nack manual)  → ack.ack() para TODAS → fila limpa ✅
     ├── handler chama acks[i].nack() para alguns itens             → esses voltam imediato 🔁 / restantes deletados ✅
     ├── SqsMessageValidationException sem filter (validação falhou) → nack() para TODAS → retry → DLQ ☠️
     ├── filter re-throws / sem filter (outra exceção)              → nenhuma deletada → visibilityTimeout expira → retenta 🔁
     └── após maxReceiveCount                                       → DLQ ☠️
```

Configure na fila SQS:
- **`VisibilityTimeout`**: deve ser maior que o tempo máximo de processamento. Configurar também via `visibilityTimeout` na lib para consistência
- **`maxReceiveCount`**: número de tentativas antes de ir para a DLQ (recomendado: 3–5)
- **Dead Letter Queue**: fila separada para mensagens que falharam todas as tentativas

> **Atenção:** se o `visibilityTimeout` expirar antes do handler terminar, a mensagem volta à fila e pode ser processada por outro consumer simultaneamente. O `ApproximateReceiveCount` incrementa mesmo que o handler original ainda esteja executando. Dimensione o `visibilityTimeout` com margem ou implemente idempotência no handler — ver seção [6. Processamento longo — trade-offs e padrões](#6-processamento-longo--trade-offs-e-padrões).

---

## 15. Graceful Shutdown

O NestJS chama `onModuleDestroy` ao receber SIGTERM. A lib para de receber novas mensagens e aguarda os batches em andamento terminarem.

```
SIGTERM recebido
     │
     ▼
consumer.stop()          ← para de receber novas mensagens (aguarda ReceiveMessage atual)
     │
     ▼
aguardar batches ativos  ← até SQS_SHUTDOWN_TIMEOUT_MS (padrão: 25s)
     │
     ├── batches terminam antes → shutdown limpo ✅
     └── timeout atingido       → warning + encerra mesmo assim ⚠️
```

**Variáveis de ambiente:**

| Variável | Padrão | Descrição |
|---|---|---|
| `SQS_SHUTDOWN_TIMEOUT_MS` | `25000` | Tempo máximo aguardando batches em andamento |

> Sempre configure `stopTimeout` ≥ 30s no ECS task definition para absorver o `waitTimeSeconds` (até 20s) + o drain dos batches ativos.

---

## 16. Healthcheck

Integração com `@nestjs/terminus` via `SqsHealthIndicator`:

```ts
// health.controller.ts
@Controller("health")
export class HealthController {
  constructor(
    private readonly health:    HealthCheckService,
    private readonly sqsHealth: SqsHealthIndicator,
  ) {}

  @Get()
  @HealthCheck()
  check() {
    return this.health.check([
      () => this.sqsHealth.check("sqs"),
    ]);
  }
}
```

> `SqsHealthIndicator` usa `Scope.TRANSIENT` seguindo o padrão interno do `@nestjs/terminus` (v11+). A classe `HealthIndicator` foi removida — não a estenda em implementações customizadas.

**Resposta — todos os consumers rodando:**
```json
{
  "status": "ok",
  "info": {
    "sqs": {
      "status": "up",
      "consumers": [
        { "queue": "orders-queue",        "running": true, "idle": true  },
        { "queue": "notifications-queue", "running": true, "idle": false }
      ]
    }
  }
}
```

**Resposta — consumer parado:**
```json
{
  "status": "error",
  "error": {
    "sqs": {
      "status": "down",
      "consumers": [
        { "queue": "orders-queue", "running": false, "idle": true }
      ],
      "stoppedQueues": ["orders-queue"]
    }
  }
}
```

`idle: false` indica que há um batch em processamento no momento da consulta.

---

## 17. IAM mínimo

Policy mínima para a task role do ECS:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "sqs:ReceiveMessage",
        "sqs:DeleteMessage",
        "sqs:ChangeMessageVisibility",
        "sqs:GetQueueAttributes"
      ],
      "Resource": "arn:aws:sqs:REGION:ACCOUNT_ID:QUEUE_NAME"
    }
  ]
}
```

Para `SqsProducer`, adicionar:

```json
{
  "Effect": "Allow",
  "Action": [
    "sqs:SendMessage",
    "sqs:SendMessageBatch"
  ],
  "Resource": "arn:aws:sqs:REGION:ACCOUNT_ID:QUEUE_NAME"
}
```

---

## 18. Arquitetura interna

### 17.1 Visão geral dos componentes

```mermaid
graph TD
  SqsModule["SqsModule (API pública)"]
  SqsCoreModule["SqsCoreModule (global: true)"]

  SqsModule -->|forRoot importa| SqsCoreModule

  SqsCoreModule -->|provê globalmente| SqsRegistry
  SqsCoreModule -->|provê globalmente SQS_REGISTRY| SqsRegistry
  SqsCoreModule -->|provê| SqsManager
  SqsCoreModule -->|provê| SqsExplorer
  SqsCoreModule -->|provê| SqsMetadataAccessor
  SqsCoreModule -->|provê| SqsExceptionHandler
  SqsCoreModule -->|provê| SqsProducer
  SqsCoreModule -->|provê| SqsHealthIndicator

  SqsModule -->|"forFeature injeta SQS_REGISTRY (via SqsCoreModule)"| SqsRegistry
  SqsModule -->|forFeature registra filas| SqsRegistry

  SqsExplorer -->|usa| SqsMetadataAccessor
  SqsExplorer -->|register / registerBatch| SqsManager

  SqsManager  -->|lê config| SqsRegistry
  SqsManager  -->|cria| Consumer
  SqsManager  -->|constrói| SqsExecutionContext
  SqsManager  -->|constrói| SqsAckRef
  SqsManager  -->|delega erros| SqsExceptionHandler

  SqsExecutionContext -->|expõe| SqsArgumentsHost
  SqsProducer         -->|usa client| SqsRegistry
  SqsHealthIndicator  -->|lê status| SqsManager
```

### 17.2 Sequência de inicialização

```
NestFactory.create()
  → SqsModule.forRootAsync()     : delega para SqsCoreModule.forRootAsync()
  → SqsCoreModule (global: true) : SqsRegistry.init(), SQSClient criado; exporta SQS_REGISTRY
  → SqsModule.forFeature()       : injeta SQS_REGISTRY (via SqsCoreModule, classe diferente —
                                   contorna a restrição NestJS de mesmo contexto de módulo)
                                   → registry.addQueue() para filas estáticas
                                   → classes injetáveis auto-registradas como providers + addQueue()
  → SqsExplorer.onModuleInit()  : scan providers → metadataAccessor → manager.register()
  → SqsManager.register()       : Consumer.create(shouldDeleteMessages: false) + consumer.start()
  → [mensagem chega na fila]
  → Consumer.handleMessageBatch()
  → SqsManager.dispatch() / dispatchBatch()
  → resolveArgs() → pipes aplicados
  → handler chamado
  → handler resolve → ack.ack() → DeleteMessageCommand
     ou handler lança → tryHandle → filter / markFailed
```

### 17.3 Pipeline de execução por mensagem

```
SQS Message
    │
    ▼
Consumer (sqs-consumer, shouldDeleteMessages: false)
    │
    ▼
SqsManager.handleMessageBatch()
    │
    ▼  para cada mensagem
SqsAckRef criado (ReceiptHandle encapsulado)
    │
    ▼
SqsManager.dispatch()
    │
    ├── SqsExecutionContext(message, queueName, queueUrl, ackRef)
    │       expõe: getPayload(), getMessageAttributes(), getAttributes(), getAck()
    │
    ▼
resolveArgs() / resolveBatchArgs()
    │
    ├── @SqsPayload           → ctx.getPayload()            → [handler pipes] → [param pipes]
    ├── @SqsMessageAttributes → ctx.getMessageAttributes() → [handler pipes] → [param pipes]
    ├── @SqsContext           → ctx                        → sem pipes (ctx.getAttributes() disponível)
    └── @SqsAck               → SqsAckRef                  → sem pipes
    │
    ▼
handler(...args)
    │
    ├── sucesso
    │       └── ack.ack() → DeleteMessageCommand → fila limpa ✅
    │
    └── exceção
            │
            ▼
        SqsExceptionHandler.tryHandle(err, host, filters)
            │
            ├── filter swallows (resolve sem throw)
            │       → retorna true → ack.ack() → DeleteMessageCommand ✅
            │
            ├── filter re-throws
            │       → tryHandle propaga → dispatch captura
            │       → ack.markFailed() → sem DeleteMessage → retenta 🔁
            │
            └── nenhum filter (tryHandle retorna false)
                    │
                    ├── SqsMessageValidationException (validação)
                    │       → logger.warn → nack() → ChangeMessageVisibility(0) → retry → DLQ ☠️
                    │
                    └── outra exceção (erro de processamento)
                            → SqsObservabilityService.captureException() (se configurado)
                            → logger.error()
                            → ack.markFailed() → sem DeleteMessage → retenta 🔁
```

### 17.4 Responsabilidade de cada classe

| Classe / Token | Responsabilidade |
|---|---|
| `SqsModule` | API pública: `forRoot`/`forRootAsync` são thin wrappers que importam `SqsCoreModule`; `forFeature` registra filas e providers de domínio |
| `SqsCoreModule` | Módulo global interno (padrão TypeORM): provê todos os providers de infraestrutura (`SqsRegistry`, `SqsManager`, `SqsExplorer`, etc.) e exporta o token `SQS_REGISTRY`; classe separada de `SqsModule` para contornar a restrição NestJS que impede módulos globais de injetarem em módulos dinâmicos da mesma classe |
| `SQS_REGISTRY` | Alias string do `SqsRegistry` exportado pelo `SqsCoreModule`; usado pelo `forFeature` para injetar o registry sem tocar no contexto de módulo de `SqsModule` |
| `SQS_FEATURE_INITIALIZER` | Token interno do provider factory do `forFeature`; executa o `registry.addQueue()` para cada fila (estática ou via classe) durante a inicialização do módulo |
| `SqsRegistry` | Armazenar config de filas e instância do `SQSClient`; fonte da verdade |
| `SqsExplorer` | Discovery de handlers via `DiscoveryService`; orquestração do boot |
| `SqsMetadataAccessor` | Único ponto de leitura de `Reflect.getMetadata` da lib |
| `SqsManager` | Ciclo de vida dos `Consumer`; dispatch de mensagens; ack explícito via `DeleteMessageCommand`; graceful shutdown |
| `SqsExecutionContext` | Wrapper sobre `Message`; parse de payload/messageAttributes/attributes; expõe `getAck()` para acesso em filters |
| `SqsArgumentsHost` | Adapter `ArgumentsHost` para o contexto SQS; `getType()` retorna `"sqs"` |
| `SqsAckRef` | Encapsula `ReceiptHandle`; `ack()` → `DeleteMessageCommand`; `nack()` → visibilidade 0; `markFailed()` previne ack sem re-throw |
| `SqsExceptionHandler` | `tryHandle()` — roteia exceções para filters; retorna `boolean` (true = filter executou, false = não há filter) |
| `SqsObservabilityService` | Interface opcional para captura de exceções não tratadas (Sentry, Datadog, etc.) |
| `SqsProducer` | Publicar mensagens via `SendMessage` / `SendMessageBatch` |
| `SqsHealthIndicator` | Expor status dos consumers para `@nestjs/terminus` |
| `SqsValidationPipe` | Bridge entre `class-validator` e o pipeline de pipes da lib |

### 17.5 Logs de inicialização

Com `LOG_LEVEL=debug`, o módulo emite logs estruturados durante o boot mostrando todos os handlers descobertos e os consumers iniciados. Em produção (`LOG_LEVEL=log`), nenhum desses logs aparece.

| Origem | Nível | `message` | Quando |
|---|---|---|---|
| `SqsExplorer` | `debug` | `"SQS handler mapped"` | Por handler `@SqsHandler` descoberto |
| `SqsExplorer` | `debug` | `"SQS batch handler mapped"` | Por handler `@SqsHandlerBatch` descoberto |
| `SqsExplorer` | `warn` | `"Request-scoped handler detected — singleton instance will be used"` | Provider com `Scope.REQUEST` |
| `SqsExplorer` | `debug` | `"SQS transport initialized"` | Fim do `onModuleInit` — contém `handlers`, `queues` e `summary` |
| `SqsManager` | `debug` | `"SQS consumer started"` | Após `consumer.start()` — contém `batchSize`, `visibilityTimeout`, `waitTimeSeconds`, `concurrency`, `handlerType` |
| `SqsManager` | `debug` | `"SQS consumer stopped"` | Por consumer parado no shutdown |
| `SqsManager` | `debug` | `"Waiting for in-flight batches to finish"` | Início do drain com `pendingBatches` e `timeoutMs` |
| `SqsManager` | `debug` | `"Graceful shutdown complete — all in-flight batches finished"` | Drain concluído antes do timeout |
| `SqsManager` | `warn` | `"Graceful shutdown timeout reached — some batches may not have finished"` | Timeout atingido |

> Para inspecionar o boot em produção pontualmente, setar `LOG_LEVEL=debug` temporariamente na task definition e observar o CloudWatch Logs.

---

## 19. Limitações conhecidas

- **Request-scoped providers** (`Scope.REQUEST`) não são suportados em handlers — a instância singleton será usada e um warning será logado na inicialização
- **`@UseInterceptors`** não é suportado nesta versão
- **Fan-out com `@SqsHandlerBatch`** não é suportado — apenas `@SqsHandler` suporta múltiplos handlers por fila
- **Processamento longo:** não há suporte a lock renewal automático. Para handlers que podem exceder o `visibilityTimeout`, use `visibilityTimeout` alto na configuração da fila combinado com idempotência no handler, ou delegue o processamento longo para um sistema de jobs dedicado (ECS Fargate, Step Functions, AWS Batch). Ver seção [6. Processamento longo — trade-offs e padrões](#6-processamento-longo--trade-offs-e-padrões)
- **`sendBatch()` aceita no máximo 10 mensagens** por chamada — limite do SQS; faça o chunking manualmente para volumes maiores
- **Fila não registrada no registry** lança `SqsQueueNotFoundException` com mensagem descritiva indicando o nome da fila e o contexto onde o erro ocorreu (`SqsManager.register`, `SqsManager.registerBatch`, `SqsProducer.send`, `SqsProducer.sendBatch`)
