/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package E2E_Data_Engineer_Commerce;

import Deserializer.JSONValueDeserializationSchema;
import Dto.SalesPerCategory;
import Dto.SalesPerDay;
import Dto.SalesPerMonth;
import Dto.Transaction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.elasticsearch.sink.Elasticsearch7SinkBuilder;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.elasticsearch7.shaded.org.apache.http.HttpHost;
import org.apache.flink.elasticsearch7.shaded.org.elasticsearch.action.index.IndexRequest;
import org.apache.flink.elasticsearch7.shaded.org.elasticsearch.client.Requests;
import org.apache.flink.elasticsearch7.shaded.org.elasticsearch.common.xcontent.XContentType;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.Statement;
import org.apache.flink.connector.jdbc.JdbcSink;

import static utils.JsonUtil.convertTransactionToJson;

public class DataStreamJob {
	private static final String jdbcUrl = "jdbc:postgresql://localhost:5432/postgres";
	private static final String username = "postgres";
	private static final String password = "postgres";

		public static void main(String[] args) throws Exception {
		// Sets up the execution environment, which is the main entry point
		// to building Flink applications.
		final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

		String topic = "gerson_financial_transactions";

		KafkaSource<Transaction> source = KafkaSource.<Transaction>builder()
				.setBootstrapServers("localhost:9092")
				.setTopics(topic)
				.setGroupId("flink-group")
				.setStartingOffsets(OffsetsInitializer.latest())
				.setValueOnlyDeserializer(new JSONValueDeserializationSchema())
				.build();

		DataStream<Transaction> transactionStream =  env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source");

		transactionStream.print();

			Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
			Statement statement = conn.createStatement();

			JdbcExecutionOptions execOptions = new JdbcExecutionOptions.Builder()
					.withBatchSize(1000)
					.withBatchIntervalMs(200)
					.withMaxRetries(5)
					.build();

			JdbcConnectionOptions connOptions = new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
					.withUrl(jdbcUrl)
					.withDriverName("org.postgresql.Driver")
					.withUsername(username)
					.withPassword(password)
					.build();

			//Create table transactions postgre
			statement.execute(
					"CREATE TABLE IF NOT EXISTS transactions(" +
							"transaction_id VARCHAR(255) PRIMARY KEY NOT NULL," +
							"product_id VARCHAR(255) NOT NULL," +
							"product_name VARCHAR(255) NOT NULL," +
							"product_category VARCHAR(255) NOT NULL," +
							"product_price DOUBLE PRECISION," +
							"product_quantity INTEGER," +
							"product_brand VARCHAR(255) NOT NULL," +
							"total_amount DOUBLE PRECISION," +
							"currency VARCHAR(255) NOT NULL," +
							"customer_id VARCHAR(255) NOT NULL," +
							"transaction_date TIMESTAMP NOT NULL," +
							"payment_method VARCHAR(255) NOT NULL)"
			);

			//Create table sales per category postgre
			statement.execute(
					"CREATE TABLE IF NOT EXISTS sales_per_category (" +
							"transaction_date DATE, " +
							"category VARCHAR(255), " +
							"total_sales DOUBLE PRECISION, " +
							"PRIMARY KEY (transaction_date, category))"
			);

			//Create table sales per day to postgre
			statement.execute(
					"CREATE TABLE IF NOT EXISTS sales_per_day (" +
							"transaction_date DATE PRIMARY KEY, " +
							"total_sales DOUBLE PRECISION " +
							")"
			);

			//Create table sales per month to postgre
			statement.execute(
					"CREATE TABLE IF NOT EXISTS sales_per_month (" +
							"year INTEGER, " +
							"month INTEGER, " +
							"total_sales DOUBLE PRECISION, " +
							"PRIMARY KEY (year, month))"
			);

			statement.close();
			conn.close();

			//Insert data with sink, from kafka broker to postgre
			transactionStream.addSink(JdbcSink.sink(
							"INSERT INTO transactions(" +
									"transaction_id, product_id, product_name, product_category, " +
									"product_price, product_quantity, product_brand, total_amount, " +
									"currency, customer_id, transaction_date, payment_method) " +
									"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) " +
									"ON CONFLICT (transaction_id) DO UPDATE SET	" +
									"product_id = EXCLUDED.product_id, " +
									"product_name= EXCLUDED.product_name, " +
									"product_category= EXCLUDED.product_category, " +
									"product_price= EXCLUDED.product_price, " +
									"product_quantity= EXCLUDED.product_quantity, " +
									"product_brand= EXCLUDED.product_brand, " +
									"total_amount= EXCLUDED.total_amount, " +
									"currency= EXCLUDED.currency, " +
									"customer_id= EXCLUDED.customer_id, " +
									"transaction_date= EXCLUDED.transaction_date, " +
									"payment_method= EXCLUDED.payment_method " +
									"WHERE transactions.transaction_id = EXCLUDED.transaction_id",
							(JdbcStatementBuilder<Transaction>) (preparationStatement, transaction)-> {
								preparationStatement.setString(1, transaction.getTransactionId());
								preparationStatement.setString(2, transaction.getProductId());
								preparationStatement.setString(3, transaction.getProductName());
								preparationStatement.setString(4, transaction.getProductCategory());
								preparationStatement.setDouble(5, transaction.getProductPrice());
								preparationStatement.setInt(6, transaction.getProductQuantity());
								preparationStatement.setString(7, transaction.getProductBrand());
								preparationStatement.setDouble(8, transaction.getTotalAmount());
								preparationStatement.setString(9, transaction.getCurrency());
								preparationStatement.setString(10, transaction.getCustomerId());
								preparationStatement.setTimestamp(11, transaction.getTransactionDate());
								preparationStatement.setString(12, transaction.getPaymentMethod());
							},
							execOptions,
							connOptions
					)
			).name("Insert into transaction table sink");

			transactionStream.map(
					transaction -> {
						Date transactionDate = new Date(System.currentTimeMillis());
						String category = transaction.getProductCategory();
						double totalSales = transaction.getTotalAmount();
						return new SalesPerCategory(transactionDate, category, totalSales);
					}
			).keyBy(SalesPerCategory::getCategory)
					.reduce((salesPerCategory, t1) -> {
						salesPerCategory.setTotalSales(salesPerCategory.getTotalSales() + t1.getTotalSales());
						return salesPerCategory;
			}).addSink(JdbcSink.sink(
					"INSERT INTO sales_per_category(transaction_date, category, total_sales) " +
							"VALUES (?,?,?) " +
							"ON CONFLICT (transaction_date, category) DO UPDATE SET " +
							"total_sales = EXCLUDED.total_sales " +
							"WHERE sales_per_category.category = EXCLUDED.category " +
							"AND sales_per_category.transaction_date = EXCLUDED.transaction_date",
							(JdbcStatementBuilder<SalesPerCategory>) (preparedStatement, salesPerCategory)-> {
								preparedStatement.setDate(1, new Date(System.currentTimeMillis()));
								preparedStatement.setString(2, salesPerCategory.getCategory());
								preparedStatement.setDouble(3, salesPerCategory.getTotalSales());
							},
							execOptions,
							connOptions
					)).name("Insert into sales per category table");

			transactionStream.map(
							transaction -> {
								Date transactionDate = new Date(System.currentTimeMillis());
								double totalSales = transaction.getTotalAmount();
								return new SalesPerDay(transactionDate, totalSales);
							}
					).keyBy(SalesPerDay::getTransactionDate)
					.reduce((salesPerDay, t1) -> {
						salesPerDay.setTotalSales(salesPerDay.getTotalSales() + t1.getTotalSales());
						return salesPerDay;
					}).addSink(JdbcSink.sink(
							"INSERT INTO sales_per_day(transaction_date, total_sales) " +
									"VALUES (?,?) " +
									"ON CONFLICT (transaction_date) DO UPDATE SET " +
									"total_sales = EXCLUDED.total_sales " +
									"WHERE sales_per_day.transaction_date = EXCLUDED.transaction_date",
							(JdbcStatementBuilder<SalesPerDay>) (preparedStatement, salesPerDay)-> {
								preparedStatement.setDate(1, new Date(System.currentTimeMillis()));
								preparedStatement.setDouble(2, salesPerDay.getTotalSales());
							},
							execOptions,
							connOptions
					)).name("Insert into sales per day table");

			transactionStream.map(
							transaction -> {
								Date transactionDate = new Date(System.currentTimeMillis());
								int month = transactionDate.toLocalDate().getMonth().getValue();
								int year = transactionDate.toLocalDate().getYear();
								double totalSales = transaction.getTotalAmount();
								return new SalesPerMonth(year, month, totalSales);
							}
					).keyBy(SalesPerMonth::getMonth)
					.reduce((salesPerMonth, t1) -> {
						salesPerMonth.setTotalSales(salesPerMonth.getTotalSales() + t1.getTotalSales());
						return salesPerMonth;
					}).addSink(JdbcSink.sink(
							"INSERT INTO sales_per_month(year, month, total_sales) " +
									"VALUES (?,?,?) " +
									"ON CONFLICT (year, month) DO UPDATE SET " +
									"total_sales = EXCLUDED.total_sales " +
									"WHERE sales_per_month.year = EXCLUDED.year " +
									"AND sales_per_month.month = EXCLUDED.month ",
							(JdbcStatementBuilder<SalesPerMonth>) (preparedStatement, salesPerMonth)-> {
								preparedStatement.setInt(1, salesPerMonth.getYear());
								preparedStatement.setInt(2, salesPerMonth.getMonth());
								preparedStatement.setDouble(3, salesPerMonth.getTotalSales());
							},
							execOptions,
							connOptions
					)).name("Insert into sales per month table");

			transactionStream.sinkTo(
					new Elasticsearch7SinkBuilder<Transaction>()
							.setHosts(new HttpHost("localhost", 9200, "http"))
							.setEmitter((transaction, runtimeContext, requestIndexer) -> {

								System.out.println("Sending transaction: " + transaction.getTransactionId());

								String json = convertTransactionToJson(transaction);
								IndexRequest indexRequest = Requests.indexRequest()
										.index("transactions")
										.id(transaction.getTransactionId())
										.source(json, XContentType.JSON);
								requestIndexer.add(indexRequest);
							})
							.build()
			).name("Sink Elasticsearch");

			// Execute program, beginning computation.
		env.execute("Gerson Data Realtime With Flink");
	}
}
