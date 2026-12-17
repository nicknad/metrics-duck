using System.Collections;
using System.Globalization;
using OpenTelemetry;
using OpenTelemetry.Resources;

namespace MetricsDuck.Internal;

/// <summary>
/// Copies OpenTelemetry tags into plain string key/value arrays while the batch is still valid.
/// </summary>
internal static class AttributeNormalizer
{
    internal const string OverflowTagName = "otel.metric.overflow";

    public static string Normalize(object? value)
    {
        return value switch
        {
            null => string.Empty,
            string text => text,
            bool flag => flag ? "true" : "false",
            IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
            IEnumerable items => NormalizeEnumerable(items),
            _ => value.ToString() ?? string.Empty,
        };
    }

    public static (string[] Keys, string[] Values) Copy(ReadOnlyTagCollection tags)
    {
        var count = tags.Count;
        if (count == 0)
        {
            return (Array.Empty<string>(), Array.Empty<string>());
        }

        var keys = new string[count];
        var values = new string[count];
        var written = 0;

        foreach (var tag in tags)
        {
            Set(keys, values, ref written, tag.Key, tag.Value);
        }

        return Finish(keys, values, written);
    }

    public static (string[] Keys, string[] Values) Copy(ReadOnlyFilteredTagCollection tags)
    {
        var keys = new List<string>();
        var values = new List<string>();

        foreach (var tag in tags)
        {
            var existing = keys.IndexOf(tag.Key);
            if (existing >= 0)
            {
                values[existing] = Normalize(tag.Value);
            }
            else
            {
                keys.Add(tag.Key);
                values.Add(Normalize(tag.Value));
            }
        }

        return (keys.ToArray(), values.ToArray());
    }

    public static (string[] Keys, string[] Values) Copy(Resource resource)
    {
        var keys = new List<string>();
        var values = new List<string>();

        foreach (var attribute in resource.Attributes)
        {
            var existing = keys.IndexOf(attribute.Key);
            if (existing >= 0)
            {
                values[existing] = Normalize(attribute.Value);
            }
            else
            {
                keys.Add(attribute.Key);
                values.Add(Normalize(attribute.Value));
            }
        }

        return (keys.ToArray(), values.ToArray());
    }

    public static bool IsOverflow(string[] keys, string[] values)
    {
        for (var i = 0; i < keys.Length; i++)
        {
            if (string.Equals(keys[i], OverflowTagName, StringComparison.Ordinal) &&
                string.Equals(values[i], "true", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static void Set(string[] keys, string[] values, ref int written, string key, object? value)
    {
        for (var i = 0; i < written; i++)
        {
            if (string.Equals(keys[i], key, StringComparison.Ordinal))
            {
                values[i] = Normalize(value);
                return;
            }
        }

        keys[written] = key;
        values[written] = Normalize(value);
        written++;
    }

    private static (string[] Keys, string[] Values) Finish(string[] keys, string[] values, int written)
    {
        if (written == keys.Length)
        {
            return (keys, values);
        }

        Array.Resize(ref keys, written);
        Array.Resize(ref values, written);
        return (keys, values);
    }

    private static string NormalizeEnumerable(IEnumerable values)
    {
        var parts = new List<string>();
        foreach (var item in values)
        {
            parts.Add(Normalize(item));
        }

        return "[" + string.Join(",", parts) + "]";
    }
}
