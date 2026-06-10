# E2E Data Engineer With Data Visualization

<P>End to end data engineer with tools Docker Compose, Kafka(Control Center & Apache Zookeeper), Apache Flink, Postgres and than Elasticsearch/Kibana for Data Visualization.</P>

# Architecture
![Dashboard](/Evidence-end_to_end/System_Architectur.png)
<P>This project developed for real time sales analytics and built using Docker Compose to manage the required infrastructure components, including Apache Flink, Elasticsearch/Kibana, and Postgres. Application process financial transaction from Kafka performs aggregations with Apache Zookeeper and Control Center, and then load to data store in Postgres and Elasticsearch/Kibana for further analysis or Data Visualization</P>

# Deep Learn
1. Set up infrastructure components with docker compose
   - Initialize docker compose
  ![Dashboard](/Evidence-end_to_end/initialize_docker_ccompose.png)

   - Set running and make the docker container Healthy
  ![Dashboard](/Evidence-end_to_end/docker-container.png)
2. Create config for process load data to Kafka
   - Initialize config to generate data and load kafka with python file
   ![Dashboard](/Evidence-end_to_end/initialize_config_to%20_generate_data&load_kafka.png)

   - Execute main file and delivered data to kafka success
   ![Dashboard](/Evidence-end_to_end/delivered_data_to_kafka_success_1.png)

   - Make sure result data is find in server Kafka broker
   ![Dashboard](/Evidence-end_to_end/delivered_data_to_kafka_success_2.png)
3. Set configuration Flink Engine and Process Deliver data from Kafka broker
   - Update config flink engine in config file & Create jobs flink with java file for compile and running flink UI
   ![Dashboard](/Evidence-end_to_end/setup_flink_engine_before_consume_data_from_kafka_1.png)
   ![Dashboard](/Evidence-end_to_end/setup_flink_engine_before_consume_data_from_kafka_2.png)

   - Processing deliver data from Kafka broker to Flink
   ![Dashboard](/Evidence-end_to_end/processing_delivered_metadata_from_kafka_to_flink_1.png)
   ![Dashboard](/Evidence-end_to_end/processing_delivered_metadata_from_kafka_to_flink_2.png)
   ![Dashboard](/Evidence-end_to_end/processing_delivered_metadata_from_kafka_to_flink_3.png)
   ![Dashboard](/Evidence-end_to_end/processing_delivered_metadata_from_kafka_to_flink_4.png)

4. Set up config for process load from Flink to Data Store & Load Data to Postgres
   - Create config & set query Create and Insert to data store Postgres
   ![Dashboard](/Evidence-end_to_end/setup_config_flink_to_postgre_&_set_query_create_&_insert_data_from_flink_to_postgre_1.png)
   ![Dashboard](/Evidence-end_to_end/setup_config_flink_to_postgre_&_set_query_create_&_insert_data_from_flink_to_postgre_2.png)
   ![Dashboard](/Evidence-end_to_end/setup_config_flink_to_postgre_&_set_query_create_&_insert_data_from_flink_to_postgre_3.png)
   ![Dashboard](/Evidence-end_to_end/setup_config_flink_to_postgre_&_set_query_create_&_insert_data_from_flink_to_postgre_4.png)

   - Process load from flink to data store postgres
   ![Dashboard](/Evidence-end_to_end/Run_process_create_table&insert_data_from_flink_to_postgre.png)

   - Make sure table & data already create & insert in Postgres
   ![Dashboard](/Evidence-end_to_end/Result_success_create_table_in_postgres.png)
   ![Dashboard](/Evidence-end_to_end/Result_data_success_insert_in_postgres.png)

5. Sync and laod data to Elasticsearch/Kibana and Create Data Visualization
   - Set jobs for load data to Elasticsearch/Kibana
   ![Dashboard](/Evidence-end_to_end/Sync_to_visualisation_elasticsearch.png)

   - Process load data to Elasticsearch/Kibana
   ![Dashboard](/Evidence-end_to_end/Process_sync_flink_to_elasticsearch.png)

   - Make status data already load in Elasticsearch/Kibana
   ![Dashboard](/Evidence-end_to_end/Data_success_delivered_to_elastic.png)

   - Create Dashboard Data View in Elasticsearch/Kibana
   ![Dashboard](/Evidence-end_to_end/Create_Dashboard_DataView_from_elasticsearch.png)

   - And Final I Create Data Visualization Elasticsearch/Kibana
   ![Dashboard](/Evidence-end_to_end/After_create_dasboard_nextTo_create_DataVisualization_in_elasticsearch_1.png)
   ![Dashboard](/Evidence-end_to_end/Create_a_DataVisualization_in_Kibana.png)
   ![Dashboard](/Evidence-end_to_end/Final_DataVisualization_Kibana.png)

### Thanks


