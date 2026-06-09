# Changelog

All notable changes to this project will be documented in this file.

## [1.0.0] - 2026-06-09

### Added

- Initial release
- `SqsModule.forRoot` / `forRootAsync` — global SQS configuration
- `SqsModule.forFeature` / `forFeatureAsync` — per-module queue registration
- `@SqsHandler` / `@SqsHandlerBatch` — single and batch message handlers
- Param decorators: `@SqsPayload`, `@SqsPayloads`, `@SqsAck`, `@SqsAcks`, `@SqsContext`, `@SqsMessageAttributes`
- Automatic validation via `design:paramtypes` (class-validator + class-transformer)
- `@Alias` decorator for snake_case → camelCase field mapping
- `SqsProducer` — typed message producer with `InjectSqsProducer`
- `SqsHealthIndicator` — NestJS Terminus health check integration
- CLS context propagation (`nestjs-cls`, optional)
- `SqsObservabilityService` interface for structured logging and metrics
- Testing utilities: `SqsTestingModule`, `SqsTestingServer`, `SqsTestingClient`
- Graceful shutdown via NestJS lifecycle hooks
