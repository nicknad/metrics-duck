using MetricsDuck.Internal;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using OpenTelemetry.Metrics;

namespace MetricsDuck;

/// <summary>
/// Registration helpers for <see cref="DuckDbMetricExporter"/>.
/// </summary>
public static class DuckDbMetricExporterExtensions
{
    /// <summary>
    /// Adds <see cref="DuckDbMetricExporter"/> and a <see cref="PeriodicExportingMetricReader"/> configured
    /// from <see cref="DuckDbMetricExporterOptions"/> to the meter provider builder.
    /// </summary>
    /// <param name="builder">Meter provider builder.</param>
    /// <param name="configure">Callback that configures the exporter and reader options.</param>
    /// <returns>The supplied <paramref name="builder"/> for chaining.</returns>
    public static MeterProviderBuilder AddDuckDbExporter(
        this MeterProviderBuilder builder,
        Action<DuckDbMetricExporterOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new DuckDbMetricExporterOptions();
        configure(options);
        return AddDuckDbExporter(builder, options);
    }

    /// <summary>
    /// Adds <see cref="DuckDbMetricExporter"/> and a <see cref="PeriodicExportingMetricReader"/> configured
    /// from <paramref name="options"/> to the meter provider builder.
    /// </summary>
    /// <param name="builder">Meter provider builder.</param>
    /// <param name="options">Exporter and reader options.</param>
    /// <returns>The supplied <paramref name="builder"/> for chaining.</returns>
    public static MeterProviderBuilder AddDuckDbExporter(
        this MeterProviderBuilder builder,
        DuckDbMetricExporterOptions options)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(options);
        var snapshot = options.Snapshot();
        snapshot.Validate();

#pragma warning disable IDISP001 // The proxy is never disposed (its Dispose is a no-op; the inner factory is host-owned). Ownership of the exporter and reader transfers to the meter provider via AddReader; DI also disposes its singleton instance and the catch disposes both on failure.
        // ADR-0013: with no explicit factory, the exporter logs through a delegating proxy that
        // the host fill paths below complete with the application's ILoggerFactory. An explicit
        // options.LoggerFactory wins and skips the proxy (and its registrations) entirely.
        MetricsDuckLoggerProxy? loggerProxy = null;
        if (snapshot.LoggerFactory is null)
        {
            loggerProxy = new MetricsDuckLoggerProxy();
            snapshot.LoggerFactory = loggerProxy;
        }
        var exporter = new DuckDbMetricExporter(snapshot);
        PeriodicExportingMetricReader? reader = null;
        try
        {
            reader = new PeriodicExportingMetricReader(
                exporter,
                snapshot.ExportIntervalMilliseconds,
                snapshot.ExportTimeoutMilliseconds,
                snapshot.MaxExportBatchSize);
            reader.TemporalityPreference = snapshot.TemporalityPreference;

            try
            {
                if (loggerProxy is null)
                {
                    builder.ConfigureServices(services => services.AddSingleton(exporter));
                }
                else
                {
                    var proxy = loggerProxy;

                    // MeterProvider-build fill: the deferred builder invokes this callback with
                    // the host IServiceProvider when the MeterProvider is constructed, covering
                    // plain-ServiceProvider resolution of only the MeterProvider (no host startup,
                    // no direct exporter resolution). In the SDK-direct builder the callback
                    // still fires at Build, but no ILoggerFactory resolves there.
                    if (builder is IDeferredMeterProviderBuilder deferredBuilder)
                    {
                        deferredBuilder.Configure((sp, _) => proxy.TrySet(sp.GetService<ILoggerFactory>()));
                    }

                    builder.ConfigureServices(services =>
                    {
                        // Host startup fills the proxy; resolving the exporter from a plain
                        // ServiceProvider (no host) fills it here instead. In the SDK-direct
                        // builder path no ILoggerFactory resolves and the proxy stays a
                        // NullLogger equivalent, preserving today's behavior.
                        services.AddSingleton<IHostedService>(
                            sp => new MetricsDuckLoggerBridgeService(sp, proxy));
                        services.AddSingleton<DuckDbMetricExporter>(sp =>
                        {
                            proxy.TrySet(sp.GetService<ILoggerFactory>());
                            return exporter;
                        });
                    });
                }
            }
            catch (NotSupportedException)
            {
                // MeterProviderBuilder instances created without DI (for example Sdk.CreateMeterProviderBuilder)
                // cannot register services; the exporter remains owned by the reader in that case.
            }

            return builder.AddReader(reader);
        }
        catch
        {
            reader?.Dispose();
            exporter.Dispose();
            throw;
        }
#pragma warning restore IDISP001
    }

    /// <summary>
    /// Registers <see cref="DuckDbMetricExporter"/> and its <see cref="PeriodicExportingMetricReader"/>
    /// with an <see cref="IServiceCollection"/> so the exporter can also be resolved directly for status,
    /// manual maintenance, or flush control.
    /// </summary>
    /// <param name="services">Application service collection.</param>
    /// <param name="configure">Callback that configures the exporter and reader options.</param>
    /// <returns>The supplied <paramref name="services"/> for chaining.</returns>
    public static IServiceCollection AddDuckDbExporter(
        this IServiceCollection services,
        Action<DuckDbMetricExporterOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new DuckDbMetricExporterOptions();
        configure(options);
        return AddDuckDbExporter(services, options);
    }

    /// <summary>
    /// Registers <see cref="DuckDbMetricExporter"/> and its <see cref="PeriodicExportingMetricReader"/>
    /// with an <see cref="IServiceCollection"/> so the exporter can also be resolved directly for status,
    /// manual maintenance, or flush control.
    /// </summary>
    /// <param name="services">Application service collection.</param>
    /// <param name="options">Exporter and reader options.</param>
    /// <returns>The supplied <paramref name="services"/> for chaining.</returns>
    public static IServiceCollection AddDuckDbExporter(
        this IServiceCollection services,
        DuckDbMetricExporterOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        var snapshot = options.Snapshot();
        snapshot.Validate();
        return services.ConfigureOpenTelemetryMeterProvider(builder => builder.AddDuckDbExporter(snapshot));
    }
}
