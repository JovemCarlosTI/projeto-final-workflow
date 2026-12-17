import csv
import logging
import os
import re
import shutil
import zipfile
from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path


LOGGER = logging.getLogger(__name__)
RAW_FILENAME = "ecommerce_retail_transactions_raw.csv"
RAW_COLUMNS = (
    "Order_ID",
    "Customer_ID",
    "Order_Date",
    "Product_Category",
    "Product_Name",
    "Quantity",
    "Unit_Price_USD",
    "Discount_Percent",
    "Payment_Method",
    "Shipping_City",
    "Country",
    "Order_Status",
    "Customer_Rating",
)
SILVER_COLUMNS = (
    "Order_ID",
    "Customer_ID",
    "Order_Date",
    "Product_Category",
    "Product_Name",
    "Quantity",
    "Unit_Price_USD",
    "Discount_Percent",
    "Payment_Method",
    "Shipping_City",
    "Country",
    "Order_Status",
    "Customer_Rating",
)
QUARANTINE_COLUMNS = RAW_COLUMNS + ("Source_Row_Number", "Quarantine_Reason")
GOLD_COLUMNS = (
    "Order_Date",
    "Product_Category",
    "Country",
    "Order_Status",
    "Order_Count",
    "Units_Sold",
    "Gross_Revenue_USD",
    "Discount_USD",
    "Net_Revenue_USD",
    "Average_Customer_Rating",
)
DATE_FORMATS = (
    "%Y-%m-%d",
    "%Y/%m/%d",
    "%d/%m/%Y",
    "%m-%d-%Y",
    "%d-%m-%Y",
    "%d %b %Y",
    "%d %B %Y",
)
COUNTRY_ALIASES = {
    "au": "Australia",
    "australia": "Australia",
    "ca": "Canada",
    "canada": "Canada",
    "de": "Germany",
    "germany": "Germany",
    "in": "India",
    "india": "India",
    "uae": "United Arab Emirates",
    "uk": "United Kingdom",
    "unitedkingdom": "United Kingdom",
    "us": "United States",
    "usa": "United States",
    "unitedstates": "United States",
}
PAYMENT_ALIASES = {
    "upi": "UPI",
    "netbanking": "Net Banking",
    "paypal": "PayPal",
    "debitcard": "Debit Card",
    "creditcard": "Credit Card",
    "cashondelivery": "Cash on Delivery",
    "cod": "Cash on Delivery",
}
MONEY_QUANTUM = Decimal("0.01")


def _normalized_key(value):
    return re.sub(r"[^a-z0-9]", "", value.casefold())


def _clean_text(value):
    return re.sub(r"\s+", " ", (value or "").strip())


def _parse_date(value, row_number):
    cleaned = (value or "").strip()
    for date_format in DATE_FORMATS:
        try:
            return datetime.strptime(cleaned, date_format).date().isoformat()
        except ValueError:
            continue
    raise ValueError(f"Invalid Order_Date on CSV row {row_number}: {value!r}")


def _parse_decimal(value, field, row_number, default=None):
    cleaned = (value or "").strip()
    if not cleaned:
        return default
    try:
        number = Decimal(cleaned)
    except InvalidOperation as error:
        raise ValueError(f"Invalid {field} on CSV row {row_number}: {value!r}") from error
    if not number.is_finite():
        raise ValueError(f"Invalid {field} on CSV row {row_number}: {value!r}")
    return number


def _money(value):
    return value.quantize(MONEY_QUANTUM, rounding=ROUND_HALF_UP)


def _atomic_write_csv(path, columns, rows):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = path.with_name(f".{path.name}.tmp")
    try:
        with temporary_path.open("w", newline="", encoding="utf-8") as output:
            writer = csv.DictWriter(output, fieldnames=columns)
            writer.writeheader()
            writer.writerows(rows)
        os.replace(temporary_path, path)
    finally:
        if temporary_path.exists():
            temporary_path.unlink()


def ingest_bronze(archive_path, bronze_dir):
    """Extract the source CSV from the downloaded Kaggle archive into Bronze."""
    archive_path = Path(archive_path)
    if not archive_path.is_file():
        raise FileNotFoundError(f"Dataset archive not found: {archive_path}")

    bronze_path = Path(bronze_dir) / RAW_FILENAME
    with zipfile.ZipFile(archive_path) as archive:
        csv_members = [
            member
            for member in archive.infolist()
            if not member.is_dir() and member.filename.casefold().endswith(".csv")
        ]
        matching_members = [
            member for member in csv_members
            if Path(member.filename).name.casefold() == RAW_FILENAME.casefold()
        ]
        if len(matching_members) > 1:
            raise ValueError(f"Dataset archive contains multiple files named {RAW_FILENAME}")
        if matching_members:
            source_member = matching_members[0]
        elif len(csv_members) == 1:
            source_member = csv_members[0]
        else:
            raise ValueError(
                "Could not identify a unique source CSV in the dataset archive"
            )

        bronze_path.parent.mkdir(parents=True, exist_ok=True)
        temporary_path = bronze_path.with_name(f".{bronze_path.name}.tmp")
        try:
            with archive.open(source_member) as source, temporary_path.open("wb") as target:
                shutil.copyfileobj(source, target)
            os.replace(temporary_path, bronze_path)
        finally:
            if temporary_path.exists():
                temporary_path.unlink()

    LOGGER.info("Bronze source persisted to %s", bronze_path)
    return str(bronze_path)


def transform_silver(raw_path, silver_path, quarantine_path):
    """Clean transaction rows and persist discarded rows for manual review."""
    raw_path = Path(raw_path)
    with raw_path.open("r", newline="", encoding="utf-8-sig") as source:
        reader = csv.DictReader(source)
        missing_columns = set(RAW_COLUMNS) - set(reader.fieldnames or ())
        if missing_columns:
            raise ValueError(f"Source CSV is missing columns: {sorted(missing_columns)}")

        output_rows = []
        quarantined_rows = []
        seen_raw_rows = set()
        seen_order_ids = set()
        duplicate_rows = 0
        invalid_quantities = 0

        for row_number, row in enumerate(reader, start=2):
            raw_key = tuple(row.get(column, "") or "" for column in RAW_COLUMNS)
            if raw_key in seen_raw_rows:
                duplicate_rows += 1
                quarantined_rows.append(
                    {
                        **{column: row.get(column, "") or "" for column in RAW_COLUMNS},
                        "Source_Row_Number": row_number,
                        "Quarantine_Reason": "duplicate_exact",
                    }
                )
                continue
            seen_raw_rows.add(raw_key)

            order_id = _clean_text(row.get("Order_ID"))
            if not order_id:
                raise ValueError(f"Missing Order_ID on CSV row {row_number}")
            if order_id in seen_order_ids:
                raise ValueError(
                    f"Conflicting duplicate Order_ID {order_id!r} on CSV row {row_number}"
                )
            seen_order_ids.add(order_id)

            quantity_value = _parse_decimal(row.get("Quantity"), "Quantity", row_number)
            if quantity_value is None or quantity_value != quantity_value.to_integral_value():
                raise ValueError(f"Quantity must be an integer on CSV row {row_number}")
            quantity = int(quantity_value)
            if quantity <= 0:
                invalid_quantities += 1
                quarantined_rows.append(
                    {
                        **{column: row.get(column, "") or "" for column in RAW_COLUMNS},
                        "Source_Row_Number": row_number,
                        "Quarantine_Reason": "non_positive_quantity",
                    }
                )
                continue

            unit_price = _parse_decimal(row.get("Unit_Price_USD"), "Unit_Price_USD", row_number)
            discount = _parse_decimal(
                row.get("Discount_Percent"), "Discount_Percent", row_number, default=Decimal("0")
            )
            rating = _parse_decimal(
                row.get("Customer_Rating"), "Customer_Rating", row_number
            )
            if unit_price is None or unit_price < 0:
                raise ValueError(f"Unit_Price_USD must be non-negative on CSV row {row_number}")
            if discount is None or not Decimal("0") <= discount <= Decimal("100"):
                raise ValueError(f"Discount_Percent must be between 0 and 100 on CSV row {row_number}")
            if rating is not None and not Decimal("0") <= rating <= Decimal("5"):
                raise ValueError(f"Customer_Rating must be between 0 and 5 on CSV row {row_number}")

            payment_method = _clean_text(row.get("Payment_Method"))
            country = _clean_text(row.get("Country"))
            payment_method = PAYMENT_ALIASES.get(
                _normalized_key(payment_method), payment_method.title()
            )
            country = COUNTRY_ALIASES.get(_normalized_key(country), country.title())

            output_rows.append(
                {
                    "Order_ID": order_id,
                    "Customer_ID": _clean_text(row.get("Customer_ID")),
                    "Order_Date": _parse_date(row.get("Order_Date", ""), row_number),
                    "Product_Category": _clean_text(row.get("Product_Category")).title(),
                    "Product_Name": _clean_text(row.get("Product_Name")).title(),
                    "Quantity": quantity,
                    "Unit_Price_USD": f"{_money(unit_price):.2f}",
                    "Discount_Percent": f"{discount.normalize():f}",
                    "Payment_Method": payment_method,
                    "Shipping_City": _clean_text(row.get("Shipping_City")).title(),
                    "Country": country,
                    "Order_Status": _clean_text(row.get("Order_Status")).title(),
                    "Customer_Rating": "" if rating is None else f"{rating.normalize():f}",
                }
            )

    output_rows.sort(key=lambda item: item["Order_ID"])
    _atomic_write_csv(quarantine_path, QUARANTINE_COLUMNS, quarantined_rows)
    _atomic_write_csv(silver_path, SILVER_COLUMNS, output_rows)
    LOGGER.info(
        "Silver persisted to %s (%d rows); quarantine persisted to %s "
        "(%d exact duplicates and %d invalid quantities)",
        silver_path,
        len(output_rows),
        quarantine_path,
        duplicate_rows,
        invalid_quantities,
    )
    return str(silver_path)


def aggregate_gold(silver_path, gold_path):
    """Aggregate transaction and delivered-sales metrics by date/category/country/status."""
    groups = {}
    with Path(silver_path).open("r", newline="", encoding="utf-8") as source:
        reader = csv.DictReader(source)
        missing_columns = set(SILVER_COLUMNS) - set(reader.fieldnames or ())
        if missing_columns:
            raise ValueError(f"Silver CSV is missing columns: {sorted(missing_columns)}")

        for row_number, row in enumerate(reader, start=2):
            key = (
                row["Order_Date"],
                row["Product_Category"],
                row["Country"],
                row["Order_Status"],
            )
            metrics = groups.setdefault(
                key,
                {
                    "order_count": 0,
                    "units_sold": 0,
                    "gross_revenue": Decimal("0"),
                    "discount": Decimal("0"),
                    "rating_total": Decimal("0"),
                    "rating_count": 0,
                },
            )
            metrics["order_count"] += 1

            if row["Order_Status"] == "Delivered":
                quantity = int(row["Quantity"])
                gross = _money(Decimal(row["Unit_Price_USD"]) * quantity)
                discount = _money(
                    gross * Decimal(row["Discount_Percent"]) / Decimal("100")
                )
                metrics["units_sold"] += quantity
                metrics["gross_revenue"] += gross
                metrics["discount"] += discount

            if row["Customer_Rating"]:
                rating = _parse_decimal(
                    row["Customer_Rating"], "Customer_Rating", row_number
                )
                metrics["rating_total"] += rating
                metrics["rating_count"] += 1

    output_rows = []
    for key in sorted(groups):
        metrics = groups[key]
        average_rating = (
            _money(metrics["rating_total"] / metrics["rating_count"])
            if metrics["rating_count"]
            else ""
        )
        gross = _money(metrics["gross_revenue"])
        discount = _money(metrics["discount"])
        output_rows.append(
            {
                "Order_Date": key[0],
                "Product_Category": key[1],
                "Country": key[2],
                "Order_Status": key[3],
                "Order_Count": metrics["order_count"],
                "Units_Sold": metrics["units_sold"],
                "Gross_Revenue_USD": f"{gross:.2f}",
                "Discount_USD": f"{discount:.2f}",
                "Net_Revenue_USD": f"{gross - discount:.2f}",
                "Average_Customer_Rating": (
                    "" if average_rating == "" else f"{average_rating:.2f}"
                ),
            }
        )

    _atomic_write_csv(gold_path, GOLD_COLUMNS, output_rows)
    LOGGER.info("Gold metrics persisted to %s (%d aggregate rows)", gold_path, len(output_rows))
    return str(gold_path)
