import great_expectations as gx
from great_expectations.core.batch import RuntimeBatchRequest
import json
import os

def setup_great_expectations():
    """Initialiser Great Expectations et créer les suites d'attentes."""

    # Créer le contexte GE
    context = gx.get_context()

    # ── Définir la source de données ─────────────────────────
    datasource_config = {
        "name": "news_articles_datasource",
        "class_name": "Datasource",
        "module_name": "great_expectations.datasource",
        "execution_engine": {
            "class_name": "PandasExecutionEngine",
            "module_name": "great_expectations.execution_engine",
        },
        "data_connectors": {
            "runtime_connector": {
                "class_name": "RuntimeDataConnector",
                "module_name": "great_expectations.datasource.data_connector",
                "batch_identifiers": ["batch_id", "source"],
            }
        },
    }
    context.add_datasource(**datasource_config)

    # ── Créer la suite d'attentes ─────────────────────────────
    suite_name = "news_articles_quality_suite"
    context.add_expectation_suite(expectation_suite_name=suite_name)

    print(f"✓ Great Expectations initialisé")
    print(f"  Suite: {suite_name}")
    return context, suite_name


if __name__ == "__main__":
    setup_great_expectations()
    print("Setup terminé")