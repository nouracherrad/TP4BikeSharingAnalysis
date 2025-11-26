package org.sdia;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;
import static org.apache.spark.sql.functions.*;

public class BikeSharingAnalysis {
    public static void main(String[] args) {

        // Créer SparkSession
        SparkSession spark = SparkSession.builder()
                .appName("BikeSharingAnalysis")
                .master("local[*]")
                .getOrCreate();

        // Charger le CSV dans DataFrame
        Dataset<Row> bikeDF = spark.read()
                .option("header", "true")      // la première ligne contient les noms de colonnes
                .option("inferSchema", "true") // déduit automatiquement les types
                .csv("bike_sharing.csv");

        // Afficher le schema
        bikeDF.printSchema();

        // Afficher les 5 premières lignes
        bikeDF.show(5);

        // Compter le nombre total de rentals
        long totalRentals = bikeDF.count();
        System.out.println("Total rentals: " + totalRentals);

        // Créer une vue temporaire pour SQL
        bikeDF.createOrReplaceTempView("bike_rentals_view");
        // 1. Tous les rentals > 30 minutes
        Dataset<Row> longRentals = spark.sql("SELECT * FROM bike_rentals_view WHERE duration_minutes > 30");
        longRentals.show();

        // 2. Tous les rentals commençant à "Station A"
        Dataset<Row> stationA = spark.sql("SELECT * FROM bike_rentals_view WHERE start_station = 'Station A'");
        stationA.show();

        // 3. Calculer le total des revenus
        Dataset<Row> totalRevenue = spark.sql("SELECT SUM(price) AS total_revenue FROM bike_rentals_view");
        totalRevenue.show();
        // 1. Nombre de rentals par start station
        Dataset<Row> rentalsPerStation = spark.sql(
                "SELECT start_station, COUNT(*) AS rental_count FROM bike_rentals_view GROUP BY start_station"
        );
        rentalsPerStation.show();

        // 2. Durée moyenne par start station
        Dataset<Row> avgDuration = spark.sql(
                "SELECT start_station, AVG(duration_minutes) AS avg_duration FROM bike_rentals_view GROUP BY start_station"
        );
        avgDuration.show();

        // 3. Station la plus populaire
        Dataset<Row> mostPopularStation = spark.sql(
                "SELECT start_station, COUNT(*) AS rental_count FROM bike_rentals_view " +
                        "GROUP BY start_station ORDER BY rental_count DESC LIMIT 1"
        );
        mostPopularStation.show();
        // Extraire l'heure de start_time
        Dataset<Row> rentalsWithHour = bikeDF.withColumn("hour", hour(col("start_time")));
        rentalsWithHour.createOrReplaceTempView("bike_rentals_hourly");

        // Compter les rentals par heure
        Dataset<Row> rentalsPerHour = spark.sql(
                "SELECT hour, COUNT(*) AS rentals_count FROM bike_rentals_hourly GROUP BY hour ORDER BY hour"
        );
        rentalsPerHour.show();

        // Station la plus populaire le matin (7-12)
        Dataset<Row> popularMorning = spark.sql(
                "SELECT start_station, COUNT(*) AS rentals_count FROM bike_rentals_hourly " +
                        "WHERE hour BETWEEN 7 AND 12 " +
                        "GROUP BY start_station ORDER BY rentals_count DESC LIMIT 1"
        );
        popularMorning.show();
        // 1. Age moyen des utilisateurs
        Dataset<Row> avgAge = spark.sql("SELECT AVG(age) AS avg_age FROM bike_rentals_view");
        avgAge.show();

        // 2. Nombre d'utilisateurs par genre
        Dataset<Row> usersByGender = spark.sql("SELECT gender, COUNT(*) AS count FROM bike_rentals_view GROUP BY gender");
        usersByGender.show();

        // 3. Répartition par groupe d'âge
        Dataset<Row> ageGroups = spark.sql(
                "SELECT CASE " +
                        "WHEN age BETWEEN 18 AND 30 THEN '18-30' " +
                        "WHEN age BETWEEN 31 AND 40 THEN '31-40' " +
                        "WHEN age BETWEEN 41 AND 50 THEN '41-50' " +
                        "ELSE '51+' END AS age_group, " +
                        "COUNT(*) AS count " +
                        "FROM bike_rentals_view " +
                        "GROUP BY age_group " +
                        "ORDER BY count DESC"
        );
        ageGroups.show();

        spark.stop();
    }
}
