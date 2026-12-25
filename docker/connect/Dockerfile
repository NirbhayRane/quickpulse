FROM quay.io/debezium/connect:3.8.0.Final

# Confluent S3 sink, under the Confluent Community License
ARG PLUGIN=confluentinc-kafka-connect-s3-12.2.0
RUN cd /tmp \
 && curl -fsSLO https://hub-downloads.confluent.io/api/plugins/confluentinc/kafka-connect-s3/versions/12.2.0/$PLUGIN.zip \
 && echo "7b72579aa0db902e28025d72ca2803a3a6d537bc  $PLUGIN.zip" | sha1sum -c - \
 && cd /kafka/connect && unzip -q /tmp/$PLUGIN.zip \
 && rm /tmp/$PLUGIN.zip
