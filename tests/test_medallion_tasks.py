import csv
import tempfile
import unittest
import zipfile
from pathlib import Path

from medallion_tasks import aggregate_gold, ingest_bronze, transform_silver


RAW_HEADER = (
    "Order_ID,Customer_ID,Order_Date,Product_Category,Product_Name,Quantity,"
    "Unit_Price_USD,Discount_Percent,Payment_Method,Shipping_City,Country,"
    "Order_Status,Customer_Rating\n"
)


class MedallionPipelineTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)

    def tearDown(self):
        self.temp_dir.cleanup()

    def _write_source(self, rows):
        source = self.root / "source.csv"
        with source.open("w", encoding="utf-8", newline="") as output:
            output.write(RAW_HEADER)
            for row in rows:
                output.write(row + "\n")
        return source

    def test_bronze_extract_replaces_the_existing_file(self):
        archive_path = self.root / "dataset.zip"
        csv_contents = RAW_HEADER.encode("utf-8")
        with zipfile.ZipFile(archive_path, "w") as archive:
            archive.writestr("nested/ecommerce_retail_transactions_raw.csv", csv_contents)

        bronze_dir = self.root / "bronze"
        first_result = Path(ingest_bronze(archive_path, bronze_dir))
        first_bytes = first_result.read_bytes()
        second_result = Path(ingest_bronze(archive_path, bronze_dir))

        self.assertEqual(first_result, second_result)
        self.assertEqual(second_result.read_bytes(), first_bytes)
        self.assertFalse((bronze_dir / ".ecommerce_retail_transactions_raw.csv.tmp").exists())

    def test_silver_cleans_types_deduplicates_and_is_idempotent(self):
        valid_delivered = (
            "ORD000001,CUST00001,2026-04-03,books,self-help book,3,10.25,10,"
            "U.P.I,,USA,Delivered,5"
        )
        valid_shipped = (
            "ORD000002,CUST00002,03/04/2026,Electronics,Headphones,2,20.00,,"
            "NetBanking,Toronto,CA,Shipped,"
        )
        invalid_quantity = (
            "ORD000003,CUST00003,2026/04/03,Fashion,Formal Shirt,0,15.00,0,"
            "Pay Pal,London,U.K.,Delivered,4"
        )
        source = self._write_source(
            [valid_delivered, valid_delivered, valid_shipped, invalid_quantity]
        )
        silver_path = self.root / "silver" / "clean.csv"
        quarantine_path = self.root / "quarantine" / "discarded.csv"

        transform_silver(source, silver_path, quarantine_path)
        first_bytes = silver_path.read_bytes()
        first_quarantine_bytes = quarantine_path.read_bytes()
        transform_silver(source, silver_path, quarantine_path)

        with silver_path.open(newline="", encoding="utf-8") as silver_file:
            rows = list(csv.DictReader(silver_file))
        with quarantine_path.open(newline="", encoding="utf-8") as quarantine_file:
            quarantined_rows = list(csv.DictReader(quarantine_file))
        self.assertEqual(
            silver_path.read_bytes(),
            first_bytes,
            "A saída Silver deve permanecer idêntica após reexecutar a transformação.",
        )
        self.assertEqual(
            quarantine_path.read_bytes(),
            first_quarantine_bytes,
            "A quarentena deve permanecer idêntica após reexecutar a transformação.",
        )
        self.assertEqual(
            [row["Order_ID"] for row in rows],
            ["ORD000001", "ORD000002"],
            "A Silver deve conter apenas os dois pedidos válidos e sem duplicatas.",
        )
        self.assertEqual(
            rows[0]["Order_Date"],
            "2026-04-03",
            "A data do primeiro pedido deve estar normalizada para o formato ISO.",
        )
        self.assertEqual(
            rows[0]["Payment_Method"],
            "UPI",
            "O método de pagamento U.P.I deve ser padronizado como UPI.",
        )
        self.assertEqual(
            rows[0]["Country"],
            "United States",
            "A sigla USA deve ser normalizada para United States.",
        )
        self.assertEqual(
            rows[1]["Order_Date"],
            "2026-04-03",
            "A data no formato dia/mês/ano deve ser convertida para o formato ISO.",
        )
        self.assertEqual(
            rows[1]["Discount_Percent"],
            "0",
            "Desconto ausente deve ser preenchido com zero.",
        )
        self.assertEqual(
            rows[1]["Country"],
            "Canada",
            "A sigla CA deve ser normalizada para Canada.",
        )
        self.assertEqual(
            [
                (row["Order_ID"], row["Source_Row_Number"], row["Quarantine_Reason"])
                for row in quarantined_rows
            ],
            [
                ("ORD000001", "3", "duplicate_exact"),
                ("ORD000003", "5", "non_positive_quantity"),
            ],
            "A quarentena deve registrar a duplicata e a quantidade inválida "
            "com suas linhas de origem e respectivos motivos.",
        )

    def test_gold_computes_delivered_sales_and_replaces_results(self):
        source = self._write_source(
            [
                "ORD000001,CUST00001,2026-04-03,books,book,3,10.25,10,UPI,"
                "London,USA,Delivered,5",
                "ORD000002,CUST00002,2026-04-03,books,book,2,10.00,0,UPI,"
                "Toronto,USA,Delivered,4",
                "ORD000003,CUST00003,2026-04-03,books,book,1,10.00,0,UPI,"
                "London,USA,Cancelled,",
            ]
        )
        silver_path = self.root / "silver.csv"
        quarantine_path = self.root / "quarantine.csv"
        gold_path = self.root / "gold" / "metrics.csv"
        transform_silver(source, silver_path, quarantine_path)

        aggregate_gold(silver_path, gold_path)
        first_bytes = gold_path.read_bytes()
        aggregate_gold(silver_path, gold_path)

        with gold_path.open(newline="", encoding="utf-8") as gold_file:
            rows = list(csv.DictReader(gold_file))
        self.assertEqual(gold_path.read_bytes(), first_bytes)
        delivered = next(row for row in rows if row["Order_Status"] == "Delivered")
        cancelled = next(row for row in rows if row["Order_Status"] == "Cancelled")
        self.assertEqual(delivered["Order_Count"], "2")
        self.assertEqual(delivered["Units_Sold"], "5")
        self.assertEqual(delivered["Gross_Revenue_USD"], "50.75")
        self.assertEqual(delivered["Discount_USD"], "3.08")
        self.assertEqual(delivered["Net_Revenue_USD"], "47.67")
        self.assertEqual(delivered["Average_Customer_Rating"], "4.50")
        self.assertEqual(cancelled["Order_Count"], "1")
        self.assertEqual(cancelled["Net_Revenue_USD"], "0.00")

    def test_silver_rejects_unexpected_dates(self):
        for invalid_date in ("not-a-date", ""):
            with self.subTest(invalid_date=invalid_date):
                source = self._write_source(
                    [
                        f"ORD000001,CUST00001,{invalid_date},books,book,1,10.00,0,UPI,"
                        "London,USA,Delivered,5",
                    ]
                )
                with self.assertRaisesRegex(ValueError, "Invalid Order_Date"):
                    transform_silver(
                        source,
                        self.root / "silver.csv",
                        self.root / "quarantine.csv",
                    )


if __name__ == "__main__":
    unittest.main()
