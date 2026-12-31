using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace MetricsDuck.Internal;

/// <summary>
/// Logger factory handed to the exporter at construction (registration time, before any host
/// service provider exists in the DI paths). Fill paths registered in
/// <c>DuckDbMetricExporterExtensions</c> complete it with the application's
/// <see cref="ILoggerFactory"/> (ADR-0013); until then it behaves like
/// <see cref="Microsoft.Extensions.Logging.Abstractions.NullLogger"/>: disabled, calls dropped.
/// The inner factory is host-owned and is never disposed here.
/// </summary>
internal sealed class MetricsDuckLoggerProxy : ILoggerFactory
{
    private readonly Lock fillGate = new();
    private ILoggerFactory? innerFactory;
    private List<Action>? fillCallbacks;

    internal ILoggerFactory? InnerFactory => Volatile.Read(ref this.innerFactory);

    internal void TrySet(ILoggerFactory? factory)
    {
        if (factory is null)
        {
            return;
        }

        if (Interlocked.CompareExchange(ref this.innerFactory, factory, null) is not null)
        {
            return;
        }

        List<Action>? callbacks;
        lock (this.fillGate)
        {
            callbacks = this.fillCallbacks;
            this.fillCallbacks = null;
        }

        if (callbacks is null)
        {
            return;
        }

        foreach (var callback in callbacks)
        {
            try
            {
                callback();
            }
            catch (Exception)
            {
                // Fill callbacks are diagnostics only; a throwing callback must not break the fill path.
            }
        }
    }

    /// <summary>
    /// Registers a one-time callback invoked when the proxy is first filled with the host factory
    /// (immediately, if already filled). Used to replay the startup configuration echo, which is
    /// emitted at exporter construction before any DI fill path can run.
    /// </summary>
    internal void RegisterOnFill(Action callback)
    {
        ArgumentNullException.ThrowIfNull(callback);
        var alreadyFilled = Volatile.Read(ref this.innerFactory) is not null;
        if (!alreadyFilled)
        {
            lock (this.fillGate)
            {
                alreadyFilled = Volatile.Read(ref this.innerFactory) is not null;
                if (!alreadyFilled)
                {
                    (this.fillCallbacks ??= []).Add(callback);
                }
            }
        }

        if (alreadyFilled)
        {
            callback();
        }
    }

    public ILogger CreateLogger(string categoryName)
    {
        ArgumentException.ThrowIfNullOrEmpty(categoryName);
        return new DelegatingLogger(this, categoryName);
    }

    public void AddProvider(ILoggerProvider provider)
    {
        ArgumentNullException.ThrowIfNull(provider);
        // Providers belong to the host-owned inner factory; the proxy only forwards to it.
    }

    public void Dispose()
    {
        // The inner factory (when filled) is owned by the host service provider.
    }

    private sealed class DelegatingLogger(MetricsDuckLoggerProxy proxy, string category) : ILogger
    {
        private ILogger? resolved;

        private ILogger? ResolveInner()
        {
            var cached = Volatile.Read(ref this.resolved);
            if (cached is not null)
            {
                return cached;
            }

            var factory = proxy.InnerFactory;
            if (factory is null)
            {
                return null;
            }

            var created = factory.CreateLogger(category);
            return Interlocked.CompareExchange(ref this.resolved, created, null) ?? created;
        }

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull
        {
            return this.ResolveInner()?.BeginScope(state);
        }

        public bool IsEnabled(LogLevel logLevel)
        {
            return this.ResolveInner()?.IsEnabled(logLevel) ?? false;
        }

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            this.ResolveInner()?.Log(logLevel, eventId, state, exception, formatter);
        }
    }
}

/// <summary>
/// Fills the exporter's delegating logger proxy with the host <see cref="ILoggerFactory"/> when
/// the host starts its hosted services. Ordering against meter-provider creation does not
/// matter: logs before the fill are dropped (today's <c>NullLogger</c> behavior) and logs after
/// it forward to the application pipeline (ADR-0013).
/// </summary>
internal sealed class MetricsDuckLoggerBridgeService(IServiceProvider services, MetricsDuckLoggerProxy proxy)
    : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        proxy.TrySet(services.GetService<ILoggerFactory>());
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken)
    {
        return Task.CompletedTask;
    }
}
