from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

def get_product_category_pairs(products_df, categories_df, relations_df):
    # Соединяем продукты с связями и затем с категориями
    product_category_df = (
        products_df
        .join(relations_df, "product_id", "left")  # LEFT JOIN чтобы сохранить все продукты
        .join(categories_df, "category_id", "left")  # LEFT JOIN чтобы сохранить все связи
        .select("product_name", "category_name")  # Выбираем только нужные колонки
    )
    
    return product_category_df

def create_test_data(spark):
    """Создает тестовые данные для демонстрации"""
    
    # Схема для продуктов
    products_schema = StructType([
        StructField("product_id", IntegerType(), True),
        StructField("product_name", StringType(), True)
    ])
    
    # Схема для категорий  
    categories_schema = StructType([
        StructField("category_id", IntegerType(), True),
        StructField("category_name", StringType(), True)
    ])
    
    # Схема для связей
    relations_schema = StructType([
        StructField("product_id", IntegerType(), True),
        StructField("category_id", IntegerType(), True)
    ])
    
    # Тестовые данные
    products_data = [
        (1, "iPhone 13"),
        (2, "Samsung Galaxy"),
        (3, "Наушники Sony"),
        (4, "Книга 'Война и мир'")
    ]
    
    categories_data = [
        (1, "Смартфоны"),
        (2, "Аксессуары"),
        (3, "Электроника")
    ]
    
    relations_data = [
        (1, 1),  # iPhone 13 -> Смартфоны
        (2, 1),  # Samsung Galaxy -> Смартфоны
        (3, 2),  # Наушники Sony -> Аксессуары
        # Книга не имеет категории
    ]
    
    # Создаем датафреймы
    products_df = spark.createDataFrame(products_data, products_schema)
    categories_df = spark.createDataFrame(categories_data, categories_schema) 
    relations_df = spark.createDataFrame(relations_data, relations_schema)
    
    return products_df, categories_df, relations_df

if __name__ == "__main__":
    # Создаем Spark сессию
    spark = SparkSession.builder \
        .appName("ProductCategoryTask") \
        .getOrCreate()
    
    # Создаем тестовые данные
    products_df, categories_df, relations_df = create_test_data(spark)
    
    # Вызываем наш метод
    result_df = get_product_category_pairs(products_df, categories_df, relations_df)
    
    # Показываем результат
    print("Результат:")
    result_df.show()
    
    # Останавливаем Spark
    spark.stop()