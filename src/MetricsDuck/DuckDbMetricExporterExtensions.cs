using Microsoft.Extensions.DependencyInjection;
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

#pragma warning disable IDISP001 // Ownership of the exporter and reader transfers to the meter provider via AddReader; DI also disposes its singleton instance and the catch disposes both on failure.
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
                builder.ConfigureServices(services => services.AddSingleton(exporter));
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
