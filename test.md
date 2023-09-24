---

Strimzi Operator 개념, 구성
출처 : https://strimzi.io/([Kafka](https://kafka.apache.org/)를 알고 있다고 가정합니다. 모르신다면 Concept을 이해하고 오시면 좋을 것 같습니다.)
[Strimzi](https://strimzi.io/)란 ?
Strimzi는 Apache Kafka 및 Kafka Streams 애플리케이션을 쿠버네티스(Kubernetes)에서 실행하도록 설계된 프로젝트입니다. 다음은 Strimzi의 주요 기능 및 특징입니다.
Kubernetes에 최적화된 Kafka 운영
Strimzi는 쿠버네티스와 OpenShift 클러스터에서 Apache Kafka 클러스터를 배포, 확장 및 관리하기 위한 모든 필요한 자원과 설정을 제공합니다.
Kafka 클러스터 관리
 Strimzi Operator를 사용하여 Kafka 브로커, 주제 및 사용자를 간편하게 관리할 수 있습니다.
보안
Strimzi는 Kafka 클러스터의 통신을 위한 TLS를 사용하여 암호화하고, 클라이언트 인증 및 인가를 위한 Kafka 사용자 관리를 지원합니다.
모니터링 및 로깅: 
Strimzi는 Prometheus와 Grafana를 사용하여 Kafka 클러스터의 성능 메트릭을 모니터링하며, 로깅을 위해 EFK(Elasticsearch, Fluentd, Kibana) 스택을 지원합니다.
스케일링 및 업그레이드: 
쿠버네티스의 기능을 활용하여 Kafka 클러스터의 브로커 수를 동적으로 확장/축소할 수 있습니다. 또한, Strimzi를 사용하면 Kafka 버전 간의 업그레이드도 간편해집니다.
저장소 관리: 
Persistent Volume Claims (PVC)를 사용하여 쿠버네티스 내에서 Kafka 데이터를 저장하고 관리합니다.

Strimzi Operator
Strimzi 를 처음 설치하게 되면 아래와 같은 pod list 를 볼 수 있습니다.
│ my-cluster-entity-operator-5fcbb4c4dd-bf5mb ...
│ my-cluster-kafka-0 ...
│ my-cluster-zookeeper-0 ...
│ strimzi-cluster-operator-675749c788-t4xkk ...
저는 위 [operator](https://strimzi.io/docs/operators/latest/overview#overview-components_str) 가 무슨 역할하는 지 궁금했습니다. (6번 메뉴 확인해주세요)
Operators are a method of packaging, deploying, and managing Kubernetes applications. They provide a way to extend the Kubernetes API and simplify the administration tasks associated with specific applications.
Strimzi operators support tasks related to a Kafka deployment. Strimzi custom resources provide the deployment configuration. This includes configuration for Kafka clusters, topics, users, and other components. Leveraging custom resource configuration, Strimzi operators create, configure, and manage Kafka components within a Kubernetes environment. Using operators reduces the need for manual intervention and streamlines the process of managing Kafka in a Kubernetes cluster.
Strimzi provides the following operators for managing a Kafka cluster running within a Kubernetes cluster.
- Cluster Operator
Deploys and manages Apache Kafka clusters, Kafka Connect, Kafka MirrorMaker, Kafka Bridge, Kafka Exporter, Cruise Control, and the Entity Operator
- Entity Operator
Comprises the Topic Operator and User Operator
- Topic Operator
Manages Kafka topics
- User Operator
Manages Kafka users
The Cluster Operator can deploy the Topic Operator and User Operator as part of an Entity Operator configuration at the same time as a Kafka cluster.
위 내용을 보고 한 번에 이해하기 힘들겁니다. 저는 Operator 를 이렇게 이해하고 있습니다. "k8s에서 kafka를 유용하게 관리하는 도구"
kafka는 많은 [CRD](https://kubernetes.io/docs/concepts/extend-kubernetes/api-extension/custom-resources/) 를 갖고 있습니다. 아래는 Strimzi 와 관련된 CRD 입니다.
│ NAME↑                                                                                      VERSIONS                                                                        AGE
│ kafkabridges.kafka.strimzi.io                                                              v1beta2                                                                         139d
│ kafkaconnectors.kafka.strimzi.io                                                           v1beta2                                                                         139d
│ kafkaconnects.kafka.strimzi.io                                                             v1beta2                                                                         139d
│ kafkamirrormaker2s.kafka.strimzi.io                                                        v1beta2                                                                         139d
│ kafkamirrormakers.kafka.strimzi.io                                                         v1beta2                                                                         139d
│ kafkarebalances.kafka.strimzi.io                                                           v1beta2                                                                         139d
│ kafkas.kafka.strimzi.io                                                                    v1beta2                                                                         139d
│ kafkatopics.kafka.strimzi.io                                                               v1beta2,v1beta1,v1alpha1                                                        139d
│ kafkausers.kafka.strimzi.io                                                                v1beta2,v1beta1,v1alpha1                                                        139d
위에서 보이는 CRD 들을 통해서 [connect, connector](https://strimzi.io/docs/operators/latest/overview#kafka-connect-components_str) 를 만들기도 하고 토픽을 관리하기도 합니다. 위와 같이 된다면 k8s에서 api 를 통해서 확인이 되고 모니터링할 경우에도 사용할 수 있을 것 같습니다.
topic list
>> kubectl get -n kafka kafkatopic 

NAME                                                                                               CLUSTER      PARTITIONS   REPLICATION FACTOR   READY
strimzi-store-topic---effb8e3e057afce1ecf67c3f5d8e4e3ff177fc55                                     my-cluster   1            1                    True
strimzi-topic-operator-kstreams-topic-store-changelog---b75e702040b99be8a9263134de3507fc0cc4017b   my-cluster   1            1                    True
.
.
.
temporary-topic                                                                                    my-cluster   1            1                    True
test-topic                                                                                         my-cluster   1            1                    True
또 kafkaconnectors.kafka.strimzi.io, kafkaconnects.kafka.strimzi.io 를 통해서 Connect, Connector 도 확인할 수 있습니다.
Operator 를 통해 애플리케이션과 관련된 설정, 정책, 그 밖의 정보를 Kubernetes 리소스로 중앙에서 관리할 수 있습니다.
또 Kubernetes Custom Resources를 사용하여 Kafka 및 관련 구성 요소 (예: Kafka Connect, Kafka MirrorMaker…)의 클러스터를 쉽게 배포하고 관리할 수 있습니다.
더 자세히 알고 싶다면 [strimzi](https://strimzi.io/docs/operators/latest/overview#overview-components_str) 문서를 확인해주세요. (문서 정리가 잘 되어 있습니다.)

---

Strimzi는 더 다양한 구성들이 존재합니다. Producer, Consumer, Connector, Securing , Monitoring .. 등등. 하나 하나 예제코드를 만들어볼 예정이며 다음으로 간단한 producer , consumer 만드는 방법에 대해 정리해보겠습니다.