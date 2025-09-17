from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from main import get_product_category_pairs
import pytest

@pytest.fixture(scope="module")
def spark_session():
    """Создает Spark сессию для тестов"""
    spark = SparkSession.builder \
        .appName("TestProductCategory") \
        .master("local[1]") \
        .getOrCreate()
    yield spark
    spark.stop()

def test_get_product_category_pairs(spark_session):
    """Тестирует основной метод"""
    
    # Создаем тестовые данные
    products_data = [
        (1, "Product1"),
        (2, "Product2"), 
        (3, "Product3")
    ]
    
    categories_data = [
        (1, "Category1"),
        (2, "Category2")
    ]
    
    relations_data = [
        (1, 1),  # Product1 -> Category1
        (2, 2),  # Product2 -> Category2
        # Product3 без категории
    ]
    
    # Создаем датафреймы
    products_df = spark_session.createDataFrame(products_data, ["product_id", "product_name"])
    categories_df = spark_session.createDataFrame(categories_data, ["category_id", "category_name"])
    relations_df = spark_session.createDataFrame(relations_data, ["product_id", "category_id"])
    
    # Вызываем тестируемый метод
    result_df = get_product_category_pairs(products_df, categories_df, relations_df)
    
    # Собираем результаты для проверки
    results = result_df.collect()
    
    # Проверяем что есть все ожидаемые строки
    expected_results = [
        ("Product1", "Category1"),
        ("Product2", "Category2"), 
        ("Product3", None)  # Продукт без категории
    ]
    
    # Преобразуем в множество для независимости от порядка
    actual_results = set((row.product_name, row.category_name) for row in results)
    expected_set = set(expected_results)
    
    assert actual_results == expected_set, f"Ожидалось: {expected_set}, получено: {actual_results}"

def test_empty_data(spark_session):
    """Тестирует обработку пустых данных"""
    
    # Пустые датафреймы
    empty_schema = StructType([
        StructField("product_id", IntegerType(), True),
        StructField("product_name", StringType(), True)
    ])
    
    products_df = spark_session.createDataFrame([], empty_schema)
    categories_df = spark_session.createDataFrame([], empty_schema)
    relations_df = spark_session.createDataFrame([], empty_schema)
    
    # Должен вернуть пустой датафрейм
    result_df = get_product_category_pairs(products_df, categories_df, relations_df)
    assert result_df.count() == 0

if __name__ == "__main__":
    pytest.main([__file__])