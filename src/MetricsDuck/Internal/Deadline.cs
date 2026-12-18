namespace MetricsDuck.Internal;

/// <summary>
/// Monotonic millisecond deadline shared by the exporter and staging store. A timeout scope can
/// cover multiple waits and cancellable DuckDB operations without resetting the clock per step.
/// </summary>
internal readonly struct Deadline
{
    private const long InfiniteEndTick = long.MaxValue;
    private readonly long endTick;

    private Deadline(long endTick)
    {
        this.endTick = endTick;
    }

    public static Deadline Infinite => new(InfiniteEndTick);

    public bool IsInfinite => this.endTick == InfiniteEndTick;

    public static Deadline FromTimeoutMilliseconds(int timeoutMilliseconds)
    {
        if (timeoutMilliseconds == Timeout.Infinite)
        {
            return Infinite;
        }

        if (timeoutMilliseconds < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(timeoutMilliseconds), timeoutMilliseconds, "Timeout must be non-negative or Timeout.Infinite.");
        }

        var now = Environment.TickCount64;
        var end = timeoutMilliseconds > long.MaxValue - now ? long.MaxValue : now + timeoutMilliseconds;
        return new Deadline(end);
    }

    public int RemainingMilliseconds
    {
        get
        {
            if (this.IsInfinite)
            {
                return Timeout.Infinite;
            }

            var remaining = this.endTick - Environment.TickCount64;
            if (remaining <= 0)
            {
                return 0;
            }

            return remaining > int.MaxValue ? int.MaxValue : (int)remaining;
        }
    }

    public CancellationTokenSource CreateCancellationSource()
    {
        var source = new CancellationTokenSource();
        if (this.IsInfinite)
        {
            return source;
        }

        var remaining = this.RemainingMilliseconds;
        if (remaining <= 0)
        {
            source.Cancel();
        }
        else
        {
            source.CancelAfter(remaining);
        }

        return source;
    }
}
