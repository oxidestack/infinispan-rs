# One Infinispan 15.0.19.Final member (ClusterMember.java), built for the host's architecture from the released jars
# and topology-vectors' schema classes. Build with upstream-tools/ as the context (cluster.py does).
FROM maven@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
COPY topology-vectors/pom.xml /app/pom.xml
RUN mvn -q -B -f /app/pom.xml dependency:copy-dependencies -DoutputDirectory=/app/libs
COPY topology-vectors/src/main/java/gen/AppTypes.java /app/src/gen/AppTypes.java
COPY cluster/ClusterMember.java /app/src/gen/ClusterMember.java
RUN javac -proc:full -cp '/app/libs/*' -d /app/classes /app/src/gen/AppTypes.java /app/src/gen/ClusterMember.java
ENTRYPOINT ["java", "-Djava.net.preferIPv4Stack=true", "-cp", "/app/classes:/app/libs/*", "gen.ClusterMember"]
