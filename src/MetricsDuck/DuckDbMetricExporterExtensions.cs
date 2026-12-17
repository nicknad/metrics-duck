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
        options.Validate();

#pragma warning disable IDISP001 // Ownership of the exporter and reader transfers to the meter provider via AddReader; the catch disposes both on failure.
        var exporter = new DuckDbMetricExporter(options);
        PeriodicExportingMetricReader? reader = null;
        try
        {
            reader = new PeriodicExportingMetricReader(
                exporter,
                options.ExportIntervalMilliseconds,
                options.ExportTimeoutMilliseconds,
                options.MaxExportBatchSize);
            reader.TemporalityPreference = options.TemporalityPreference;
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
}
