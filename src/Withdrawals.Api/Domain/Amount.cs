using System.Diagnostics.CodeAnalysis;
using System.Globalization;

namespace Withdrawals.Api;

/// <summary>
/// A withdrawal amount in Rand: positive, at most two decimal places, and small enough to store.
/// The service only accepts this type, so every caller (the controller, anything added later) gets the same rules.
/// Money is never rounded silently: 10.005 is rejected, not turned into 10.01.
/// </summary>
public sealed class Amount
{
    public const string Rule = "Amount must be positive, below 100,000,000,000,000,000, with at most 2 decimal places.";

    private const decimal Max = 99_999_999_999_999_999.99m; // the largest NUMERIC(19,2): 17 digits before the point

    public decimal Value { get; }

    private Amount(decimal value) => Value = value;

    public static bool TryCreate(decimal value, [NotNullWhen(true)] out Amount? amount)
    {
        amount = value > 0 && value <= Max && decimal.Round(value, 2) == value ? new Amount(value) : null;
        return amount is not null;
    }

    public override string ToString() => Value.ToString("0.00", CultureInfo.InvariantCulture);
}
