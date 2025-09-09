# Microservices Architecture Cheat Sheet

Comprehensive guide to designing, building, and operating microservices-based systems. This covers service design patterns, communication strategies, infrastructure components, and operational practices for enterprise-scale distributed systems.

---

## Table of Contents
- [Core Principles](#core-principles)
- [Service Design Patterns](#service-design-patterns)
- [API Gateway Patterns](#api-gateway-patterns)
- [Service Discovery](#service-discovery)
- [Communication Patterns](#communication-patterns)
- [Data Management](#data-management)
- [Resilience Patterns](#resilience-patterns)
- [Security Patterns](#security-patterns)
- [Deployment Strategies](#deployment-strategies)
- [Monitoring & Observability](#monitoring--observability)

---

## Core Principles

### Microservices Characteristics

| Characteristic | Description | Implementation |
|----------------|-------------|----------------|
| **Single Responsibility** | One business capability per service | Domain-driven design boundaries |
| **Decentralized** | Independent data and governance | Separate databases, autonomous teams |
| **Failure Resilient** | Handle partial system failures | Circuit breakers, timeouts, retries |
| **Highly Observable** | Comprehensive monitoring/logging | Distributed tracing, metrics, logs |
| **Automation First** | CI/CD, infrastructure as code | Automated testing, deployment pipelines |

### Service Sizing Guidelines

```yaml
# Service Complexity Matrix
Small Service (1-3 developers):
  - Lines of Code: < 10K
  - Database Tables: < 10
  - API Endpoints: < 20
  - External Dependencies: < 5

Medium Service (3-8 developers):
  - Lines of Code: 10K-50K
  - Database Tables: 10-30
  - API Endpoints: 20-50
  - External Dependencies: 5-15

Large Service (Consider splitting):
  - Lines of Code: > 50K
  - Database Tables: > 30
  - API Endpoints: > 50
  - External Dependencies: > 15
```

---

## Service Design Patterns

### Domain-Driven Design (DDD)

**Bounded Context Implementation**:
```python
# User Management Service
class UserService:
    def __init__(self):
        self.user_repository = UserRepository()
        self.event_publisher = EventPublisher()
    
    def create_user(self, user_data: UserData) -> User:
        # Domain logic within bounded context
        user = User.create(user_data)
        
        # Validate business rules
        if not self.is_email_unique(user.email):
            raise DomainException("Email already exists")
        
        # Persist and publish event
        saved_user = self.user_repository.save(user)
        self.event_publisher.publish(UserCreatedEvent(saved_user))
        
        return saved_user

# Order Management Service (Different Bounded Context)
class OrderService:
    def create_order(self, customer_id: CustomerId, items: List[OrderItem]):
        # This service has its own Customer concept
        # Not the same as User in UserService
        customer = self.customer_repository.find_by_id(customer_id)
        order = Order.create(customer, items)
        return self.order_repository.save(order)
```

### Aggregate Design Pattern

**Event Sourcing with Aggregates**:
```java
@Entity
public class OrderAggregate {
    private OrderId orderId;
    private CustomerId customerId;
    private OrderStatus status;
    private List<OrderItem> items;
    private List<DomainEvent> uncommittedEvents;
    
    public void addItem(Product product, int quantity) {
        if (status != OrderStatus.DRAFT) {
            throw new IllegalStateException("Cannot modify confirmed order");
        }
        
        OrderItem item = new OrderItem(product, quantity);
        this.items.add(item);
        
        // Record domain event
        this.addEvent(new ItemAddedToOrderEvent(orderId, item));
    }
    
    public void confirmOrder() {
        if (items.isEmpty()) {
            throw new DomainException("Cannot confirm empty order");
        }
        
        this.status = OrderStatus.CONFIRMED;
        this.addEvent(new OrderConfirmedEvent(orderId, customerId, calculateTotal()));
    }
    
    private void addEvent(DomainEvent event) {
        this.uncommittedEvents.add(event);
    }
    
    public List<DomainEvent> getUncommittedEvents() {
        return Collections.unmodifiableList(uncommittedEvents);
    }
}
```

### Saga Pattern

**Choreography-based Saga**:
```typescript
// Order Service
class OrderService {
    async createOrder(orderData: CreateOrderRequest): Promise<void> {
        const order = await this.orderRepository.save(new Order(orderData));
        
        // Publish event to start saga
        await this.eventBus.publish(new OrderCreatedEvent(order));
    }
    
    @EventHandler(PaymentFailedEvent)
    async handlePaymentFailed(event: PaymentFailedEvent): Promise<void> {
        // Compensating action
        await this.orderRepository.markAsCancelled(event.orderId);
        await this.eventBus.publish(new OrderCancelledEvent(event.orderId));
    }
}

// Payment Service
class PaymentService {
    @EventHandler(OrderCreatedEvent)
    async handleOrderCreated(event: OrderCreatedEvent): Promise<void> {
        try {
            const payment = await this.processPayment(event.customerId, event.amount);
            await this.eventBus.publish(new PaymentSuccessEvent(event.orderId, payment.id));
        } catch (error) {
            await this.eventBus.publish(new PaymentFailedEvent(event.orderId, error.message));
        }
    }
}

// Inventory Service  
class InventoryService {
    @EventHandler(PaymentSuccessEvent)
    async handlePaymentSuccess(event: PaymentSuccessEvent): Promise<void> {
        try {
            await this.reserveInventory(event.orderId);
            await this.eventBus.publish(new InventoryReservedEvent(event.orderId));
        } catch (error) {
            // Trigger compensating actions
            await this.eventBus.publish(new InventoryReservationFailedEvent(event.orderId));
        }
    }
}
```

**Orchestration-based Saga**:
```csharp
public class OrderSagaOrchestrator : ISagaOrchestrator<OrderSagaData>
{
    private readonly IPaymentService paymentService;
    private readonly IInventoryService inventoryService;
    private readonly IShippingService shippingService;
    
    public async Task<SagaResult> ExecuteAsync(OrderSagaData data)
    {
        var saga = new SagaBuilder<OrderSagaData>()
            .StartWith<ReserveInventoryStep>()
            .Then<ProcessPaymentStep>()
            .Then<ArrangeShippingStep>()
            .Then<CompleteOrderStep>()
            .Build();
            
        return await saga.ExecuteAsync(data);
    }
}

public class ReserveInventoryStep : ISagaStep<OrderSagaData>
{
    public async Task<StepResult> ExecuteAsync(OrderSagaData data)
    {
        try
        {
            await inventoryService.ReserveItems(data.OrderId, data.Items);
            return StepResult.Success();
        }
        catch (InsufficientInventoryException ex)
        {
            return StepResult.Failure(ex.Message);
        }
    }
    
    public async Task CompensateAsync(OrderSagaData data)
    {
        await inventoryService.ReleaseReservation(data.OrderId);
    }
}
```

---

## API Gateway Patterns

### Backend for Frontend (BFF)

**Multiple API Gateways for Different Clients**:
```javascript
// Mobile BFF
class MobileBFF {
    constructor(userService, productService, orderService) {
        this.userService = userService;
        this.productService = productService;
        this.orderService = orderService;
    }
    
    // Optimized for mobile - minimal data
    async getUserDashboard(userId) {
        const [user, recentOrders, recommendations] = await Promise.all([
            this.userService.getUserProfile(userId),
            this.orderService.getRecentOrders(userId, { limit: 3 }),
            this.productService.getRecommendations(userId, { limit: 5 })
        ]);
        
        return {
            user: {
                name: user.name,
                avatar: user.avatar
            },
            recentOrders: recentOrders.map(order => ({
                id: order.id,
                status: order.status,
                total: order.total
            })),
            recommendations: recommendations.map(product => ({
                id: product.id,
                name: product.name,
                price: product.price,
                image: product.thumbnailImage
            }))
        };
    }
}

// Web BFF
class WebBFF {
    // Rich data for web interface
    async getUserDashboard(userId) {
        const [user, orders, recommendations, analytics] = await Promise.all([
            this.userService.getUserProfile(userId),
            this.orderService.getOrderHistory(userId, { limit: 10 }),
            this.productService.getRecommendations(userId, { limit: 20 }),
            this.analyticsService.getUserAnalytics(userId)
        ]);
        
        return {
            user,
            orders,
            recommendations,
            analytics,
            metadata: {
                lastLogin: user.lastLogin,
                preferences: user.preferences
            }
        };
    }
}
```

### API Gateway Implementation (Kong/Envoy)

**Kong Configuration**:
```yaml
# kong.yml
_format_version: "3.0"

services:
  - name: user-service
    url: http://user-service:8080
    plugins:
      - name: rate-limiting
        config:
          minute: 100
          hour: 1000
      - name: jwt
        config:
          secret_is_base64: true
          key_claim_name: iss

  - name: order-service
    url: http://order-service:8080
    plugins:
      - name: circuit-breaker
        config:
          threshold: 5
          window_size: 30

routes:
  - name: user-routes
    service: user-service
    paths:
      - /api/v1/users
    plugins:
      - name: cors
      - name: request-transformer
        config:
          add:
            headers:
              - "X-Service:user-service"

  - name: order-routes
    service: order-service
    paths:
      - /api/v1/orders
    plugins:
      - name: response-caching
        config:
          strategy: memory
          ttl: 300
```

**Envoy Proxy Configuration**:
```yaml
# envoy.yaml
static_resources:
  listeners:
  - name: listener_0
    address:
      socket_address:
        address: 0.0.0.0
        port_value: 8080
    filter_chains:
    - filters:
      - name: envoy.filters.network.http_connection_manager
        typed_config:
          "@type": type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager
          stat_prefix: ingress_http
          http_filters:
          - name: envoy.filters.http.jwt_authn
            typed_config:
              "@type": type.googleapis.com/envoy.extensions.filters.http.jwt_authn.v3.JwtAuthentication
              providers:
                auth0:
                  issuer: https://your-tenant.auth0.com/
                  audiences:
                  - your-api-audience
                  remote_jwks:
                    http_uri:
                      uri: https://your-tenant.auth0.com/.well-known/jwks.json
              rules:
              - match:
                  prefix: "/api/secure/"
                requires:
                  provider_name: auth0
          - name: envoy.filters.http.router
          route_config:
            name: local_route
            virtual_hosts:
            - name: backend
              domains: ["*"]
              routes:
              - match:
                  prefix: "/api/users"
                route:
                  cluster: user_service
                  timeout: 5s
              - match:
                  prefix: "/api/orders"
                route:
                  cluster: order_service
                  timeout: 10s
                  retry_policy:
                    retry_on: 5xx
                    num_retries: 3

  clusters:
  - name: user_service
    type: LOGICAL_DNS
    lb_policy: ROUND_ROBIN
    load_assignment:
      cluster_name: user_service
      endpoints:
      - lb_endpoints:
        - endpoint:
            address:
              socket_address:
                address: user-service
                port_value: 8080
    health_checks:
    - timeout: 1s
      interval: 5s
      unhealthy_threshold: 3
      healthy_threshold: 2
      http_health_check:
        path: /health
```

---

## Service Discovery

### Client-Side Discovery (Eureka)

**Service Registration**:
```java
@SpringBootApplication
@EnableEurekaClient
public class UserServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(UserServiceApplication.class, args);
    }
}

// application.yml
eureka:
  client:
    service-url:
      defaultZone: http://eureka-server:8761/eureka/
    fetch-registry: true
    register-with-eureka: true
  instance:
    prefer-ip-address: true
    lease-renewal-interval-in-seconds: 10
    lease-expiration-duration-in-seconds: 30

spring:
  application:
    name: user-service
```

**Service Discovery with Load Balancing**:
```java
@Component
public class OrderServiceClient {
    
    @Autowired
    private DiscoveryClient discoveryClient;
    
    @Autowired
    private RestTemplate restTemplate;
    
    public Order getOrder(String orderId) {
        List<ServiceInstance> instances = discoveryClient.getInstances("order-service");
        
        if (instances.isEmpty()) {
            throw new ServiceUnavailableException("Order service not available");
        }
        
        // Simple round-robin load balancing
        ServiceInstance instance = instances.get(random.nextInt(instances.size()));
        String url = String.format("http://%s:%d/orders/%s", 
            instance.getHost(), instance.getPort(), orderId);
            
        return restTemplate.getForObject(url, Order.class);
    }
}

// Using Ribbon for advanced load balancing
@Configuration
public class RibbonConfiguration {
    
    @Bean
    @LoadBalanced
    public RestTemplate restTemplate() {
        return new RestTemplate();
    }
}

@Service
public class OrderServiceClient {
    
    @Autowired
    private RestTemplate restTemplate;
    
    public Order getOrder(String orderId) {
        // Ribbon automatically handles service discovery and load balancing
        return restTemplate.getForObject("http://order-service/orders/" + orderId, Order.class);
    }
}
```

### Server-Side Discovery (Consul + Consul Template)

**Consul Service Registration**:
```json
{
  "service": {
    "name": "user-service",
    "port": 8080,
    "tags": ["v1.0", "production"],
    "address": "10.0.0.100",
    "check": {
      "http": "http://10.0.0.100:8080/health",
      "interval": "10s",
      "timeout": "3s"
    },
    "meta": {
      "version": "1.0.0",
      "environment": "production"
    }
  }
}
```

**Consul Template for Dynamic Configuration**:
```hcl
# nginx.conf.tpl
upstream user-service {
{{range service "user-service"}}
  server {{.Address}}:{{.Port}} max_fails=3 fail_timeout=30s;
{{end}}
}

upstream order-service {
{{range service "order-service"}}
  server {{.Address}}:{{.Port}} max_fails=3 fail_timeout=30s;
{{end}}
}

server {
  listen 80;
  
  location /api/users {
    proxy_pass http://user-service;
    proxy_set_header Host $host;
    proxy_set_header X-Real-IP $remote_addr;
  }
  
  location /api/orders {
    proxy_pass http://order-service;
    proxy_set_header Host $host;
    proxy_set_header X-Real-IP $remote_addr;
  }
}
```

### Service Mesh Discovery (Istio)

**Service Definition**:
```yaml
apiVersion: v1
kind: Service
metadata:
  name: user-service
  labels:
    app: user-service
spec:
  selector:
    app: user-service
  ports:
  - port: 8080
    targetPort: 8080
    name: http
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: user-service
spec:
  replicas: 3
  selector:
    matchLabels:
      app: user-service
  template:
    metadata:
      labels:
        app: user-service
      annotations:
        sidecar.istio.io/inject: "true"
    spec:
      containers:
      - name: user-service
        image: user-service:v1.0
        ports:
        - containerPort: 8080
```

**Traffic Management with Istio**:
```yaml
apiVersion: networking.istio.io/v1beta1
kind: VirtualService
metadata:
  name: user-service
spec:
  hosts:
  - user-service
  http:
  - match:
    - headers:
        x-user-type:
          exact: premium
    route:
    - destination:
        host: user-service
        subset: v2
      weight: 100
  - route:
    - destination:
        host: user-service
        subset: v1
      weight: 90
    - destination:
        host: user-service
        subset: v2
      weight: 10

---
apiVersion: networking.istio.io/v1beta1
kind: DestinationRule
metadata:
  name: user-service
spec:
  host: user-service
  trafficPolicy:
    connectionPool:
      tcp:
        maxConnections: 100
      http:
        http1MaxPendingRequests: 50
        maxRequestsPerConnection: 2
    circuitBreaker:
      consecutiveErrors: 5
      interval: 30s
      baseEjectionTime: 30s
  subsets:
  - name: v1
    labels:
      version: v1
  - name: v2
    labels:
      version: v2
```

---

## Communication Patterns

### Synchronous Communication

**HTTP Client with Resilience (Feign + Hystrix)**:
```java
@FeignClient(name = "order-service", fallback = OrderServiceFallback.class)
public interface OrderServiceClient {
    
    @GetMapping("/orders/{orderId}")
    @HystrixCommand(fallbackMethod = "getOrderFallback",
        commandProperties = {
            @HystrixProperty(name = "execution.isolation.thread.timeoutInMilliseconds", value = "3000"),
            @HystrixProperty(name = "circuitBreaker.requestVolumeThreshold", value = "20"),
            @HystrixProperty(name = "circuitBreaker.errorThresholdPercentage", value = "50")
        })
    Order getOrder(@PathVariable String orderId);
    
    @PostMapping("/orders")
    Order createOrder(@RequestBody CreateOrderRequest request);
}

@Component
public class OrderServiceFallback implements OrderServiceClient {
    
    @Override
    public Order getOrder(String orderId) {
        return Order.builder()
            .id(orderId)
            .status(OrderStatus.UNKNOWN)
            .message("Order service unavailable")
            .build();
    }
    
    @Override
    public Order createOrder(CreateOrderRequest request) {
        throw new ServiceUnavailableException("Order service unavailable");
    }
}
```

**gRPC Communication**:
```protobuf
// user.proto
syntax = "proto3";

package user.v1;

service UserService {
  rpc GetUser(GetUserRequest) returns (GetUserResponse);
  rpc CreateUser(CreateUserRequest) returns (CreateUserResponse);
  rpc UpdateUser(UpdateUserRequest) returns (UpdateUserResponse);
}

message User {
  string id = 1;
  string email = 2;
  string name = 3;
  google.protobuf.Timestamp created_at = 4;
  google.protobuf.Timestamp updated_at = 5;
}

message GetUserRequest {
  string id = 1;
}

message GetUserResponse {
  User user = 1;
  bool found = 2;
}
```

```go
// Server implementation
type userServiceServer struct {
    userRepo UserRepository
    pb.UnimplementedUserServiceServer
}

func (s *userServiceServer) GetUser(ctx context.Context, req *pb.GetUserRequest) (*pb.GetUserResponse, error) {
    user, err := s.userRepo.FindByID(ctx, req.Id)
    if err != nil {
        if errors.Is(err, ErrUserNotFound) {
            return &pb.GetUserResponse{Found: false}, nil
        }
        return nil, status.Errorf(codes.Internal, "failed to get user: %v", err)
    }
    
    return &pb.GetUserResponse{
        User: &pb.User{
            Id:        user.ID,
            Email:     user.Email,
            Name:      user.Name,
            CreatedAt: timestamppb.New(user.CreatedAt),
            UpdatedAt: timestamppb.New(user.UpdatedAt),
        },
        Found: true,
    }, nil
}

// Client with retry and timeout
func NewUserServiceClient(conn *grpc.ClientConn) UserServiceClient {
    return &userServiceClient{
        client: pb.NewUserServiceClient(conn),
    }
}

func (c *userServiceClient) GetUser(ctx context.Context, userID string) (*User, error) {
    ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
    defer cancel()
    
    req := &pb.GetUserRequest{Id: userID}
    
    var resp *pb.GetUserResponse
    var err error
    
    // Retry with exponential backoff
    err = retry.Do(func() error {
        resp, err = c.client.GetUser(ctx, req)
        return err
    },
        retry.Attempts(3),
        retry.Delay(100*time.Millisecond),
        retry.DelayType(retry.BackOffDelay),
    )
    
    if err != nil {
        return nil, fmt.Errorf("failed to get user: %w", err)
    }
    
    if !resp.Found {
        return nil, ErrUserNotFound
    }
    
    return &User{
        ID:        resp.User.Id,
        Email:     resp.User.Email,
        Name:      resp.User.Name,
        CreatedAt: resp.User.CreatedAt.AsTime(),
        UpdatedAt: resp.User.UpdatedAt.AsTime(),
    }, nil
}
```

### Asynchronous Communication

**Event-Driven Architecture with Apache Kafka**:
```python
# Producer
class OrderEventProducer:
    def __init__(self, bootstrap_servers):
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda x: json.dumps(x).encode('utf-8'),
            key_serializer=lambda x: x.encode('utf-8') if x else None,
            acks='all',  # Wait for all replicas
            retries=3,
            retry_backoff_ms=1000,
            max_in_flight_requests_per_connection=1,  # Maintain order
            enable_idempotence=True
        )
    
    async def publish_order_created(self, order):
        event = {
            'event_type': 'order.created',
            'event_id': str(uuid.uuid4()),
            'timestamp': datetime.utcnow().isoformat(),
            'data': {
                'order_id': order.id,
                'customer_id': order.customer_id,
                'total': float(order.total),
                'items': [
                    {
                        'product_id': item.product_id,
                        'quantity': item.quantity,
                        'price': float(item.price)
                    } for item in order.items
                ]
            }
        }
        
        # Use order_id as partition key for ordering
        future = self.producer.send(
            topic='order.events',
            key=order.id,
            value=event
        )
        
        # Block for synchronous send
        record_metadata = future.get(timeout=10)
        logger.info(f"Event published to {record_metadata.topic}:{record_metadata.partition}:{record_metadata.offset}")

# Consumer
class OrderEventConsumer:
    def __init__(self, bootstrap_servers, group_id):
        self.consumer = KafkaConsumer(
            'order.events',
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            key_deserializer=lambda x: x.decode('utf-8') if x else None,
            auto_offset_reset='earliest',
            enable_auto_commit=False,  # Manual commit for reliability
            max_poll_records=10,
            session_timeout_ms=30000
        )
    
    def start_consuming(self):
        for message in self.consumer:
            try:
                event = message.value
                await self.handle_event(event)
                
                # Commit offset after successful processing
                self.consumer.commit()
                
            except Exception as e:
                logger.error(f"Error processing event: {e}")
                # Implement dead letter queue logic here
                
    async def handle_event(self, event):
        event_type = event.get('event_type')
        
        if event_type == 'order.created':
            await self.handle_order_created(event['data'])
        elif event_type == 'order.cancelled':
            await self.handle_order_cancelled(event['data'])
    
    async def handle_order_created(self, order_data):
        # Business logic for handling order creation
        # e.g., update inventory, send notifications
        inventory_service = InventoryService()
        await inventory_service.reserve_items(order_data['items'])
        
        notification_service = NotificationService()
        await notification_service.send_order_confirmation(
            order_data['customer_id'],
            order_data['order_id']
        )
```

**Message Schema Evolution (Avro)**:
```json
{
  "type": "record",
  "name": "OrderCreated",
  "namespace": "com.example.orders.events",
  "version": "1.0.0",
  "fields": [
    {"name": "order_id", "type": "string"},
    {"name": "customer_id", "type": "string"},
    {"name": "total", "type": "double"},
    {"name": "currency", "type": "string", "default": "USD"},
    {"name": "created_at", "type": "long", "logicalType": "timestamp-millis"},
    {
      "name": "items",
      "type": {
        "type": "array",
        "items": {
          "type": "record",
          "name": "OrderItem",
          "fields": [
            {"name": "product_id", "type": "string"},
            {"name": "quantity", "type": "int"},
            {"name": "price", "type": "double"},
            {"name": "discount", "type": ["null", "double"], "default": null}
          ]
        }
      }
    }
  ]
}
```

---

## Data Management

### Database per Service

**Service-Specific Data Models**:
```sql
-- User Service Database
CREATE TABLE users (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email VARCHAR(255) UNIQUE NOT NULL,
    password_hash VARCHAR(255) NOT NULL,
    name VARCHAR(255) NOT NULL,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_users_email ON users(email);

-- Order Service Database  
CREATE TABLE orders (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id UUID NOT NULL, -- Reference to external user
    status VARCHAR(50) NOT NULL DEFAULT 'pending',
    total DECIMAL(10,2) NOT NULL,
    currency VARCHAR(3) DEFAULT 'USD',
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE order_items (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL REFERENCES orders(id),
    product_id UUID NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price DECIMAL(10,2) NOT NULL,
    total_price DECIMAL(10,2) NOT NULL
);

CREATE INDEX idx_orders_customer_id ON orders(customer_id);
CREATE INDEX idx_orders_status ON orders(status);
CREATE INDEX idx_order_items_order_id ON order_items(order_id);
```

### Data Synchronization Patterns

**Event Sourcing Implementation**:
```csharp
public abstract class Event
{
    public Guid Id { get; } = Guid.NewGuid();
    public DateTime Timestamp { get; } = DateTime.UtcNow;
    public int Version { get; set; }
}

public class OrderCreated : Event
{
    public Guid OrderId { get; set; }
    public Guid CustomerId { get; set; }
    public decimal Total { get; set; }
    public List<OrderItemData> Items { get; set; }
}

public class OrderItemAdded : Event
{
    public Guid OrderId { get; set; }
    public Guid ProductId { get; set; }
    public int Quantity { get; set; }
    public decimal UnitPrice { get; set; }
}

public class OrderAggregate
{
    public Guid Id { get; private set; }
    public Guid CustomerId { get; private set; }
    public OrderStatus Status { get; private set; }
    public List<OrderItem> Items { get; private set; } = new List<OrderItem>();
    public decimal Total => Items.Sum(i => i.TotalPrice);
    
    private int version = 0;
    
    public static OrderAggregate Create(Guid customerId, List<OrderItemData> items)
    {
        var aggregate = new OrderAggregate();
        aggregate.Apply(new OrderCreated
        {
            OrderId = Guid.NewGuid(),
            CustomerId = customerId,
            Items = items
        });
        return aggregate;
    }
    
    public void AddItem(Guid productId, int quantity, decimal unitPrice)
    {
        Apply(new OrderItemAdded
        {
            OrderId = Id,
            ProductId = productId,
            Quantity = quantity,
            UnitPrice = unitPrice
        });
    }
    
    private void Apply(Event @event)
    {
        When(@event);
        version++;
    }
    
    private void When(Event @event)
    {
        switch (@event)
        {
            case OrderCreated e:
                Id = e.OrderId;
                CustomerId = e.CustomerId;
                Status = OrderStatus.Created;
                Items = e.Items.Select(i => new OrderItem(i.ProductId, i.Quantity, i.UnitPrice)).ToList();
                break;
                
            case OrderItemAdded e:
                Items.Add(new OrderItem(e.ProductId, e.Quantity, e.UnitPrice));
                break;
        }
    }
}

public class EventStore
{
    public async Task SaveEventsAsync(Guid aggregateId, IEnumerable<Event> events, int expectedVersion)
    {
        using var transaction = await connection.BeginTransactionAsync();
        
        try
        {
            foreach (var @event in events)
            {
                await connection.ExecuteAsync(@"
                    INSERT INTO events (aggregate_id, event_type, event_data, version, timestamp)
                    VALUES (@AggregateId, @EventType, @EventData, @Version, @Timestamp)",
                    new
                    {
                        AggregateId = aggregateId,
                        EventType = @event.GetType().Name,
                        EventData = JsonSerializer.Serialize(@event),
                        Version = ++expectedVersion,
                        Timestamp = @event.Timestamp
                    });
            }
            
            await transaction.CommitAsync();
        }
        catch
        {
            await transaction.RollbackAsync();
            throw;
        }
    }
    
    public async Task<List<Event>> GetEventsAsync(Guid aggregateId)
    {
        var eventData = await connection.QueryAsync(@"
            SELECT event_type, event_data, version, timestamp
            FROM events
            WHERE aggregate_id = @AggregateId
            ORDER BY version", new { AggregateId = aggregateId });
            
        return eventData.Select(DeserializeEvent).ToList();
    }
}
```

### CQRS (Command Query Responsibility Segregation)

**Command Side**:
```java
// Commands
public record CreateOrderCommand(UUID customerId, List<OrderItemCommand> items) implements Command;
public record AddItemToOrderCommand(UUID orderId, UUID productId, int quantity, BigDecimal unitPrice) implements Command;

// Command Handlers
@Component
public class OrderCommandHandler {
    
    private final OrderRepository orderRepository;
    private final EventBus eventBus;
    
    @CommandHandler
    public UUID handle(CreateOrderCommand command) {
        Order order = Order.create(command.customerId(), command.items());
        orderRepository.save(order);
        
        // Publish events for read side updates
        order.getUncommittedEvents().forEach(eventBus::publish);
        order.markEventsAsCommitted();
        
        return order.getId();
    }
    
    @CommandHandler
    public void handle(AddItemToOrderCommand command) {
        Order order = orderRepository.findById(command.orderId())
            .orElseThrow(() -> new OrderNotFoundException(command.orderId()));
            
        order.addItem(command.productId(), command.quantity(), command.unitPrice());
        orderRepository.save(order);
        
        order.getUncommittedEvents().forEach(eventBus::publish);
        order.markEventsAsCommitted();
    }
}
```

**Query Side**:
```java
// Read Models
@Entity
public class OrderSummaryView {
    private UUID id;
    private UUID customerId;
    private String customerName;
    private String customerEmail;
    private OrderStatus status;
    private BigDecimal total;
    private String currency;
    private LocalDateTime createdAt;
    private int itemCount;
    
    // getters, setters
}

@Entity  
public class OrderDetailsView {
    private UUID id;
    private UUID customerId;
    private String customerName;
    private OrderStatus status;
    private BigDecimal total;
    private String currency;
    private LocalDateTime createdAt;
    private List<OrderItemView> items;
    
    // getters, setters
}

// Query Handlers
@Component
public class OrderQueryHandler {
    
    private final OrderSummaryRepository orderSummaryRepository;
    private final OrderDetailsRepository orderDetailsRepository;
    
    @QueryHandler
    public Page<OrderSummaryView> handle(GetOrdersQuery query) {
        return orderSummaryRepository.findByCustomerId(
            query.customerId(), 
            PageRequest.of(query.page(), query.size())
        );
    }
    
    @QueryHandler
    public Optional<OrderDetailsView> handle(GetOrderDetailsQuery query) {
        return orderDetailsRepository.findById(query.orderId());
    }
}

// Event Handlers for Read Side Updates
@Component
public class OrderViewEventHandler {
    
    @EventHandler
    public void on(OrderCreatedEvent event) {
        // Update read models
        var orderSummary = new OrderSummaryView(
            event.getOrderId(),
            event.getCustomerId(),
            event.getCustomerName(),
            event.getCustomerEmail(),
            OrderStatus.CREATED,
            event.getTotal(),
            event.getCurrency(),
            event.getCreatedAt(),
            event.getItems().size()
        );
        orderSummaryRepository.save(orderSummary);
        
        var orderDetails = new OrderDetailsView(
            event.getOrderId(),
            event.getCustomerId(),
            event.getCustomerName(),
            OrderStatus.CREATED,
            event.getTotal(),
            event.getCurrency(),
            event.getCreatedAt(),
            convertToItemViews(event.getItems())
        );
        orderDetailsRepository.save(orderDetails);
    }
}
```

---

## Resilience Patterns

### Circuit Breaker Pattern

**Hystrix-style Circuit Breaker**:
```python
import time
import threading
from enum import Enum
from collections import deque

class CircuitState(Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"

class CircuitBreaker:
    def __init__(self, failure_threshold=5, recovery_timeout=60, expected_exception=Exception):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.expected_exception = expected_exception
        
        self.failure_count = 0
        self.last_failure_time = None
        self.state = CircuitState.CLOSED
        
        # Rolling window for success rate calculation
        self.call_history = deque(maxlen=100)
        self.lock = threading.Lock()
    
    def __call__(self, func):
        def wrapper(*args, **kwargs):
            with self.lock:
                if self.state == CircuitState.OPEN:
                    if self._should_attempt_reset():
                        self.state = CircuitState.HALF_OPEN
                    else:
                        raise Exception("Circuit breaker is OPEN")
                
                try:
                    result = func(*args, **kwargs)
                    self._on_success()
                    return result
                    
                except self.expected_exception as e:
                    self._on_failure()
                    raise e
                    
        return wrapper
    
    def _should_attempt_reset(self):
        return (time.time() - self.last_failure_time) > self.recovery_timeout
    
    def _on_success(self):
        self.call_history.append(True)
        self.failure_count = 0
        
        if self.state == CircuitState.HALF_OPEN:
            self.state = CircuitState.CLOSED
    
    def _on_failure(self):
        self.call_history.append(False)
        self.failure_count += 1
        self.last_failure_time = time.time()
        
        if self.failure_count >= self.failure_threshold:
            self.state = CircuitState.OPEN

# Usage
@CircuitBreaker(failure_threshold=3, recovery_timeout=30)
def call_external_service():
    # Simulate external service call
    response = requests.get('https://external-service.com/api/data', timeout=5)
    if response.status_code != 200:
        raise requests.RequestException("Service unavailable")
    return response.json()
```

**Advanced Circuit Breaker with Metrics**:
```go
type CircuitBreaker struct {
    name             string
    maxRequests      uint32
    interval         time.Duration
    timeout          time.Duration
    readyToTrip      func(counts Counts) bool
    onStateChange    func(name string, from State, to State)
    
    mutex      sync.RWMutex
    state      State
    generation uint64
    counts     Counts
    expiry     time.Time
}

type Counts struct {
    Requests             uint32
    TotalSuccesses       uint32
    TotalFailures        uint32
    ConsecutiveSuccesses uint32
    ConsecutiveFailures  uint32
}

type State int

const (
    StateClosed State = iota
    StateHalfOpen
    StateOpen
)

func NewCircuitBreaker(settings Settings) *CircuitBreaker {
    cb := &CircuitBreaker{
        name:          settings.Name,
        maxRequests:   settings.MaxRequests,
        interval:      settings.Interval,
        timeout:       settings.Timeout,
        readyToTrip:   settings.ReadyToTrip,
        onStateChange: settings.OnStateChange,
    }
    
    if cb.readyToTrip == nil {
        cb.readyToTrip = func(counts Counts) bool {
            return counts.ConsecutiveFailures > 5
        }
    }
    
    cb.toNewGeneration(time.Now())
    return cb
}

func (cb *CircuitBreaker) Execute(req func() (interface{}, error)) (interface{}, error) {
    generation, err := cb.beforeRequest()
    if err != nil {
        return nil, err
    }
    
    defer func() {
        e := recover()
        if e != nil {
            cb.afterRequest(generation, false)
            panic(e)
        }
    }()
    
    result, err := req()
    cb.afterRequest(generation, err == nil)
    return result, err
}

func (cb *CircuitBreaker) beforeRequest() (uint64, error) {
    cb.mutex.Lock()
    defer cb.mutex.Unlock()
    
    now := time.Now()
    state, generation := cb.currentState(now)
    
    if state == StateOpen {
        return generation, ErrOpenState
    }
    
    if state == StateHalfOpen && cb.counts.Requests >= cb.maxRequests {
        return generation, ErrTooManyRequests
    }
    
    cb.counts.onRequest()
    return generation, nil
}

func (cb *CircuitBreaker) afterRequest(before uint64, success bool) {
    cb.mutex.Lock()
    defer cb.mutex.Unlock()
    
    now := time.Now()
    state, generation := cb.currentState(now)
    
    if generation != before {
        return
    }
    
    if success {
        cb.onSuccess(state, now)
    } else {
        cb.onFailure(state, now)
    }
}
```

### Bulkhead Pattern

**Thread Pool Isolation**:
```java
@Configuration
public class ThreadPoolConfiguration {
    
    @Bean("userServiceExecutor")
    public ThreadPoolTaskExecutor userServiceExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(10);
        executor.setMaxPoolSize(20);
        executor.setQueueCapacity(100);
        executor.setThreadNamePrefix("user-service-");
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.initialize();
        return executor;
    }
    
    @Bean("orderServiceExecutor")
    public ThreadPoolTaskExecutor orderServiceExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(15);
        executor.setMaxPoolSize(30);
        executor.setQueueCapacity(200);
        executor.setThreadNamePrefix("order-service-");
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.initialize();
        return executor;
    }
}

@Service
public class ServiceOrchestrator {
    
    @Qualifier("userServiceExecutor")
    private ThreadPoolTaskExecutor userServiceExecutor;
    
    @Qualifier("orderServiceExecutor")
    private ThreadPoolTaskExecutor orderServiceExecutor;
    
    public CompletableFuture<User> getUserAsync(String userId) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return userServiceClient.getUser(userId);
            } catch (Exception e) {
                logger.error("Failed to get user: {}", userId, e);
                throw new CompletionException(e);
            }
        }, userServiceExecutor);
    }
    
    public CompletableFuture<List<Order>> getOrdersAsync(String userId) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return orderServiceClient.getOrdersByUser(userId);
            } catch (Exception e) {
                logger.error("Failed to get orders for user: {}", userId, e);
                throw new CompletionException(e);
            }
        }, orderServiceExecutor);
    }
    
    public UserDashboard getUserDashboard(String userId) {
        CompletableFuture<User> userFuture = getUserAsync(userId);
        CompletableFuture<List<Order>> ordersFuture = getOrdersAsync(userId);
        
        return CompletableFuture.allOf(userFuture, ordersFuture)
            .thenApply(v -> {
                try {
                    User user = userFuture.get();
                    List<Order> orders = ordersFuture.get();
                    return new UserDashboard(user, orders);
                } catch (Exception e) {
                    throw new CompletionException(e);
                }
            })
            .orTimeout(10, TimeUnit.SECONDS)
            .join();
    }
}
```

### Retry Pattern with Exponential Backoff

**Resilience4j Implementation**:
```java
@Configuration
public class ResilienceConfiguration {
    
    @Bean
    public Retry userServiceRetry() {
        return Retry.ofDefaults("userService");
    }
    
    @Bean
    public RetryConfig orderServiceRetryConfig() {
        return RetryConfig.custom()
            .maxAttempts(3)
            .waitDuration(Duration.ofMillis(500))
            .retryOnException(throwable -> 
                throwable instanceof IOException ||
                throwable instanceof TimeoutException)
            .retryOnResult(response -> 
                response instanceof HttpResponse && 
                ((HttpResponse) response).getStatusCode() >= 500)
            .ignoreExceptions(IllegalArgumentException.class)
            .build();
    }
    
    @Bean
    public Retry orderServiceRetry(RetryConfig orderServiceRetryConfig) {
        return Retry.of("orderService", orderServiceRetryConfig);
    }
}

@Service
public class UserService {
    
    private final UserServiceClient userServiceClient;
    private final Retry retry;
    
    public UserService(UserServiceClient userServiceClient, 
                      @Qualifier("userServiceRetry") Retry retry) {
        this.userServiceClient = userServiceClient;
        this.retry = retry;
    }
    
    public User getUser(String userId) {
        Supplier<User> decoratedSupplier = Retry.decorateSupplier(retry, () -> {
            logger.info("Attempting to get user: {}", userId);
            return userServiceClient.getUser(userId);
        });
        
        return decoratedSupplier.get();
    }
}
```

**Custom Exponential Backoff**:
```python
import asyncio
import random
import logging
from typing import Callable, Any, Optional

class ExponentialBackoffRetry:
    def __init__(
        self,
        max_retries: int = 3,
        base_delay: float = 1.0,
        max_delay: float = 60.0,
        exponential_base: float = 2.0,
        jitter: bool = True,
        retryable_exceptions: tuple = (Exception,)
    ):
        self.max_retries = max_retries
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.exponential_base = exponential_base
        self.jitter = jitter
        self.retryable_exceptions = retryable_exceptions
    
    async def __call__(self, func: Callable, *args, **kwargs) -> Any:
        last_exception = None
        
        for attempt in range(self.max_retries + 1):
            try:
                return await func(*args, **kwargs)
            except self.retryable_exceptions as e:
                last_exception = e
                
                if attempt == self.max_retries:
                    logging.error(f"Max retries ({self.max_retries}) exceeded for {func.__name__}")
                    raise e
                
                delay = min(
                    self.base_delay * (self.exponential_base ** attempt),
                    self.max_delay
                )
                
                if self.jitter:
                    # Add jitter to prevent thundering herd
                    delay *= (0.5 + random.random() * 0.5)
                
                logging.warning(
                    f"Attempt {attempt + 1} failed for {func.__name__}: {str(e)}. "
                    f"Retrying in {delay:.2f} seconds..."
                )
                
                await asyncio.sleep(delay)
        
        raise last_exception

# Usage
retry_policy = ExponentialBackoffRetry(
    max_retries=3,
    base_delay=1.0,
    max_delay=30.0,
    retryable_exceptions=(aiohttp.ClientError, asyncio.TimeoutError)
)

async def call_external_api(user_id: str) -> dict:
    async with aiohttp.ClientSession() as session:
        async with session.get(f'https://api.example.com/users/{user_id}', timeout=5) as response:
            response.raise_for_status()
            return await response.json()

# Retry the API call
user_data = await retry_policy(call_external_api, "user123")
```

---

## Security Patterns

### OAuth 2.0 with JWT

**Authorization Server**:
```java
@RestController
public class AuthController {
    
    private final AuthenticationManager authenticationManager;
    private final JwtTokenProvider tokenProvider;
    private final RefreshTokenService refreshTokenService;
    
    @PostMapping("/auth/login")
    public ResponseEntity<LoginResponse> login(@RequestBody LoginRequest request) {
        Authentication authentication = authenticationManager.authenticate(
            new UsernamePasswordAuthenticationToken(request.getUsername(), request.getPassword())
        );
        
        UserPrincipal userPrincipal = (UserPrincipal) authentication.getPrincipal();
        
        String accessToken = tokenProvider.generateAccessToken(userPrincipal);
        String refreshToken = refreshTokenService.createRefreshToken(userPrincipal.getId());
        
        return ResponseEntity.ok(new LoginResponse(accessToken, refreshToken, "Bearer"));
    }
    
    @PostMapping("/auth/refresh")
    public ResponseEntity<LoginResponse> refresh(@RequestBody RefreshTokenRequest request) {
        return refreshTokenService.findByToken(request.getRefreshToken())
            .map(refreshTokenService::verifyExpiration)
            .map(RefreshToken::getUser)
            .map(user -> {
                String accessToken = tokenProvider.generateAccessToken(UserPrincipal.create(user));
                return ResponseEntity.ok(new LoginResponse(accessToken, request.getRefreshToken(), "Bearer"));
            })
            .orElseThrow(() -> new TokenRefreshException(request.getRefreshToken(), "Invalid refresh token"));
    }
}

@Component
public class JwtTokenProvider {
    
    private static final String JWT_SECRET = "mySecretKey";
    private static final int JWT_EXPIRATION_IN_MS = 86400000; // 24 hours
    
    public String generateAccessToken(UserPrincipal userPrincipal) {
        Date expiryDate = new Date(System.currentTimeMillis() + JWT_EXPIRATION_IN_MS);
        
        return Jwts.builder()
            .setSubject(userPrincipal.getId().toString())
            .setIssuedAt(new Date())
            .setExpiration(expiryDate)
            .claim("roles", userPrincipal.getAuthorities().stream()
                .map(GrantedAuthority::getAuthority)
                .collect(Collectors.toList()))
            .signWith(SignatureAlgorithm.HS512, JWT_SECRET)
            .compact();
    }
    
    public boolean validateToken(String token) {
        try {
            Jwts.parser().setSigningKey(JWT_SECRET).parseClaimsJws(token);
            return true;
        } catch (MalformedJwtException | ExpiredJwtException | UnsupportedJwtException | IllegalArgumentException ex) {
            return false;
        }
    }
}
```

**Resource Server with JWT Validation**:
```java
@Configuration
@EnableWebSecurity
@EnableGlobalMethodSecurity(prePostEnabled = true)
public class SecurityConfig extends WebSecurityConfigurerAdapter {
    
    private final JwtAuthenticationEntryPoint unauthorizedHandler;
    private final JwtAuthenticationFilter jwtAuthenticationFilter;
    
    @Override
    protected void configure(HttpSecurity http) throws Exception {
        http.cors().and().csrf().disable()
            .exceptionHandling().authenticationEntryPoint(unauthorizedHandler).and()
            .sessionManagement().sessionCreationPolicy(SessionCreationPolicy.STATELESS).and()
            .authorizeRequests()
                .antMatchers("/api/auth/**").permitAll()
                .antMatchers("/api/public/**").permitAll()
                .antMatchers(HttpMethod.GET, "/api/users/**").hasRole("USER")
                .antMatchers(HttpMethod.POST, "/api/admin/**").hasRole("ADMIN")
                .anyRequest().authenticated();
                
        http.addFilterBefore(jwtAuthenticationFilter, UsernamePasswordAuthenticationFilter.class);
    }
}

@Component
public class JwtAuthenticationFilter extends OncePerRequestFilter {
    
    private final JwtTokenProvider tokenProvider;
    private final UserDetailsService userDetailsService;
    
    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, 
                                  FilterChain filterChain) throws ServletException, IOException {
        try {
            String jwt = getJwtFromRequest(request);
            
            if (StringUtils.hasText(jwt) && tokenProvider.validateToken(jwt)) {
                Long userId = tokenProvider.getUserIdFromToken(jwt);
                UserDetails userDetails = userDetailsService.loadUserById(userId);
                
                UsernamePasswordAuthenticationToken authentication = 
                    new UsernamePasswordAuthenticationToken(userDetails, null, userDetails.getAuthorities());
                authentication.setDetails(new WebAuthenticationDetailsSource().buildDetails(request));
                
                SecurityContextHolder.getContext().setAuthentication(authentication);
            }
        } catch (Exception ex) {
            logger.error("Could not set user authentication in security context", ex);
        }
        
        filterChain.doFilter(request, response);
    }
}
```

### API Security Patterns

**Rate Limiting**:
```python
import time
import redis
from functools import wraps
from flask import request, jsonify

class TokenBucketRateLimiter:
    def __init__(self, redis_client: redis.Redis):
        self.redis = redis_client
    
    def is_allowed(self, key: str, limit: int, window: int) -> bool:
        """
        Token bucket rate limiting
        Args:
            key: Unique identifier (user_id, ip_address, etc.)
            limit: Number of requests allowed
            window: Time window in seconds
        """
        pipeline = self.redis.pipeline()
        pipeline.multi()
        
        current_time = int(time.time())
        bucket_key = f"rate_limit:{key}"
        
        # Get current bucket state
        pipeline.hgetall(bucket_key)
        results = pipeline.execute()
        
        bucket_data = results[0] if results else {}
        
        if bucket_data:
            last_refill = int(bucket_data.get(b'last_refill', current_time))
            tokens = int(bucket_data.get(b'tokens', limit))
        else:
            last_refill = current_time
            tokens = limit
        
        # Calculate tokens to add based on time elapsed
        time_elapsed = current_time - last_refill
        tokens_to_add = time_elapsed * (limit / window)
        tokens = min(limit, tokens + int(tokens_to_add))
        
        if tokens >= 1:
            tokens -= 1
            
            # Update bucket state
            pipeline.hset(bucket_key, mapping={
                'tokens': tokens,
                'last_refill': current_time
            })
            pipeline.expire(bucket_key, window * 2)  # Clean up old buckets
            pipeline.execute()
            
            return True
        
        return False

def rate_limit(requests_per_minute: int = 60):
    def decorator(f):
        @wraps(f)
        def decorated_function(*args, **kwargs):
            # Use IP address as key, could also use user_id
            client_ip = request.environ.get('HTTP_X_REAL_IP', request.remote_addr)
            
            rate_limiter = TokenBucketRateLimiter(redis.from_url('redis://localhost:6379'))
            
            if not rate_limiter.is_allowed(client_ip, requests_per_minute, 60):
                return jsonify({
                    'error': 'Rate limit exceeded',
                    'message': f'Maximum {requests_per_minute} requests per minute allowed'
                }), 429
            
            return f(*args, **kwargs)
        return decorated_function
    return decorator

# Usage
@app.route('/api/users', methods=['GET'])
@rate_limit(requests_per_minute=100)
def get_users():
    return jsonify(users)
```

**Input Validation and Sanitization**:
```typescript
import Joi from 'joi';
import DOMPurify from 'isomorphic-dompurify';
import { Request, Response, NextFunction } from 'express';

// Request validation schemas
const schemas = {
    createUser: Joi.object({
        email: Joi.string().email().required(),
        name: Joi.string().min(2).max(50).pattern(/^[a-zA-Z\s]+$/).required(),
        age: Joi.number().integer().min(18).max(120).required(),
        bio: Joi.string().max(500).optional()
    }),
    
    createOrder: Joi.object({
        items: Joi.array().items(
            Joi.object({
                productId: Joi.string().uuid().required(),
                quantity: Joi.number().integer().min(1).max(100).required()
            })
        ).min(1).max(50).required(),
        shippingAddress: Joi.object({
            street: Joi.string().max(100).required(),
            city: Joi.string().max(50).required(),
            zipCode: Joi.string().pattern(/^\d{5}(-\d{4})?$/).required(),
            country: Joi.string().length(2).required()
        }).required()
    })
};

// Validation middleware
function validateRequest(schemaName: keyof typeof schemas) {
    return (req: Request, res: Response, next: NextFunction) => {
        const schema = schemas[schemaName];
        const { error, value } = schema.validate(req.body, {
            abortEarly: false,
            stripUnknown: true
        });
        
        if (error) {
            const errorDetails = error.details.map(detail => ({
                field: detail.path.join('.'),
                message: detail.message,
                value: detail.context?.value
            }));
            
            return res.status(400).json({
                error: 'Validation failed',
                details: errorDetails
            });
        }
        
        // Sanitize string inputs
        req.body = sanitizeInput(value);
        next();
    };
}

function sanitizeInput(obj: any): any {
    if (typeof obj === 'string') {
        // Remove potentially dangerous HTML/script content
        return DOMPurify.sanitize(obj, { ALLOWED_TAGS: [] });
    }
    
    if (Array.isArray(obj)) {
        return obj.map(sanitizeInput);
    }
    
    if (obj && typeof obj === 'object') {
        const sanitized: any = {};
        for (const [key, value] of Object.entries(obj)) {
            sanitized[key] = sanitizeInput(value);
        }
        return sanitized;
    }
    
    return obj;
}

// SQL Injection Prevention
class UserRepository {
    private db: Database;
    
    async findByEmail(email: string): Promise<User | null> {
        // Using parameterized queries prevents SQL injection
        const query = `
            SELECT id, email, name, created_at
            FROM users
            WHERE email = ? AND deleted_at IS NULL
        `;
        
        const result = await this.db.get(query, [email]);
        return result ? this.mapToUser(result) : null;
    }
    
    async createUser(userData: CreateUserData): Promise<User> {
        const query = `
            INSERT INTO users (id, email, name, bio, created_at)
            VALUES (?, ?, ?, ?, datetime('now'))
        `;
        
        const userId = crypto.randomUUID();
        await this.db.run(query, [
            userId,
            userData.email,
            userData.name,
            userData.bio || null
        ]);
        
        return this.findById(userId);
    }
}

// Usage in routes
app.post('/api/users', validateRequest('createUser'), async (req, res) => {
    try {
        const user = await userRepository.createUser(req.body);
        res.status(201).json(user);
    } catch (error) {
        res.status(500).json({ error: 'Failed to create user' });
    }
});
```

---

## Deployment Strategies

### Blue-Green Deployment

**Kubernetes Blue-Green Setup**:
```yaml
# blue-deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: user-service-blue
  labels:
    app: user-service
    version: blue
spec:
  replicas: 3
  selector:
    matchLabels:
      app: user-service
      version: blue
  template:
    metadata:
      labels:
        app: user-service
        version: blue
    spec:
      containers:
      - name: user-service
        image: user-service:v1.2.3
        ports:
        - containerPort: 8080
        env:
        - name: ENVIRONMENT
          value: "production"
        - name: DATABASE_URL
          valueFrom:
            secretKeyRef:
              name: database-secret
              key: url
        readinessProbe:
          httpGet:
            path: /health/ready
            port: 8080
          initialDelaySeconds: 30
          periodSeconds: 5
        livenessProbe:
          httpGet:
            path: /health/live
            port: 8080
          initialDelaySeconds: 60
          periodSeconds: 10

---
# green-deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: user-service-green
  labels:
    app: user-service
    version: green
spec:
  replicas: 0  # Initially scaled to 0
  selector:
    matchLabels:
      app: user-service
      version: green
  template:
    metadata:
      labels:
        app: user-service
        version: green
    spec:
      containers:
      - name: user-service
        image: user-service:v1.3.0  # New version
        ports:
        - containerPort: 8080
        env:
        - name: ENVIRONMENT
          value: "production"
        - name: DATABASE_URL
          valueFrom:
            secretKeyRef:
              name: database-secret
              key: url

---
# service.yaml
apiVersion: v1
kind: Service
metadata:
  name: user-service
spec:
  selector:
    app: user-service
    version: blue  # Points to blue initially
  ports:
  - port: 80
    targetPort: 8080
  type: ClusterIP
```

**Automated Blue-Green Deployment Script**:
```bash
#!/bin/bash

# blue-green-deploy.sh
set -e

NAMESPACE=${NAMESPACE:-default}
APP_NAME=${APP_NAME:-user-service}
NEW_IMAGE=${NEW_IMAGE}
TIMEOUT=${TIMEOUT:-300}

if [ -z "$NEW_IMAGE" ]; then
    echo "Error: NEW_IMAGE environment variable is required"
    exit 1
fi

echo "Starting blue-green deployment for $APP_NAME"
echo "New image: $NEW_IMAGE"

# Determine current active version
CURRENT_VERSION=$(kubectl get service $APP_NAME -n $NAMESPACE -o jsonpath='{.spec.selector.version}')
echo "Current active version: $CURRENT_VERSION"

# Determine target version
if [ "$CURRENT_VERSION" = "blue" ]; then
    TARGET_VERSION="green"
    OLD_VERSION="blue"
else
    TARGET_VERSION="blue"
    OLD_VERSION="green"
fi

echo "Target version: $TARGET_VERSION"

# Update target deployment with new image
echo "Updating $APP_NAME-$TARGET_VERSION deployment with image $NEW_IMAGE"
kubectl set image deployment/$APP_NAME-$TARGET_VERSION $APP_NAME=$NEW_IMAGE -n $NAMESPACE

# Scale up target deployment
echo "Scaling up $APP_NAME-$TARGET_VERSION"
kubectl scale deployment $APP_NAME-$TARGET_VERSION --replicas=3 -n $NAMESPACE

# Wait for target deployment to be ready
echo "Waiting for $APP_NAME-$TARGET_VERSION to be ready..."
kubectl rollout status deployment/$APP_NAME-$TARGET_VERSION -n $NAMESPACE --timeout=${TIMEOUT}s

# Health check
echo "Performing health check on $TARGET_VERSION"
TARGET_POD=$(kubectl get pods -n $NAMESPACE -l app=$APP_NAME,version=$TARGET_VERSION -o jsonpath='{.items[0].metadata.name}')

# Port forward for health check
kubectl port-forward $TARGET_POD 8080:8080 -n $NAMESPACE &
PORT_FORWARD_PID=$!

sleep 5

# Check health endpoint
if curl -f http://localhost:8080/health; then
    echo "Health check passed for $TARGET_VERSION"
    kill $PORT_FORWARD_PID
else
    echo "Health check failed for $TARGET_VERSION"
    kill $PORT_FORWARD_PID
    exit 1
fi

# Switch traffic to target version
echo "Switching traffic to $TARGET_VERSION"
kubectl patch service $APP_NAME -n $NAMESPACE -p '{"spec":{"selector":{"version":"'$TARGET_VERSION'"}}}'

# Wait a bit for traffic to stabilize
echo "Waiting for traffic to stabilize..."
sleep 30

# Additional health checks after switch
echo "Verifying service health after traffic switch..."
for i in {1..5}; do
    if kubectl get service $APP_NAME -n $NAMESPACE -o jsonpath='{.spec.clusterIP}' | xargs -I {} curl -f http://{}:80/health; then
        echo "Post-switch health check $i passed"
    else
        echo "Post-switch health check $i failed"
        # Rollback
        echo "Rolling back to $OLD_VERSION"
        kubectl patch service $APP_NAME -n $NAMESPACE -p '{"spec":{"selector":{"version":"'$OLD_VERSION'"}}}'
        exit 1
    fi
    sleep 5
done

# Scale down old version
echo "Scaling down old version $APP_NAME-$OLD_VERSION"
kubectl scale deployment $APP_NAME-$OLD_VERSION --replicas=0 -n $NAMESPACE

echo "Blue-green deployment completed successfully!"
echo "Active version: $TARGET_VERSION"
```

### Canary Deployment

**Istio Canary Configuration**:
```yaml
# virtual-service-canary.yaml
apiVersion: networking.istio.io/v1beta1
kind: VirtualService
metadata:
  name: user-service
spec:
  hosts:
  - user-service
  http:
  - match:
    - headers:
        canary:
          exact: "true"
    route:
    - destination:
        host: user-service
        subset: v2
  - route:
    - destination:
        host: user-service
        subset: v1
      weight: 90
    - destination:
        host: user-service
        subset: v2
      weight: 10  # 10% traffic to canary

---
apiVersion: networking.istio.io/v1beta1
kind: DestinationRule
metadata:
  name: user-service
spec:
  host: user-service
  subsets:
  - name: v1
    labels:
      version: v1
  - name: v2
    labels:
      version: v2
```

**Progressive Canary Deployment**:
```python
# canary-controller.py
import time
import requests
import logging
from kubernetes import client, config
from prometheus_client.parser import text_string_to_metric_families

class CanaryController:
    def __init__(self):
        config.load_incluster_config()
        self.k8s_apps = client.AppsV1Api()
        self.k8s_custom = client.CustomObjectsApi()
        
    def deploy_canary(self, app_name, namespace, canary_image, stages):
        """
        Progressive canary deployment with automatic promotion/rollback
        
        stages: [(traffic_percentage, duration_minutes, success_threshold), ...]
        """
        logging.info(f"Starting canary deployment for {app_name}")
        
        # Deploy canary version
        self._update_canary_deployment(app_name, namespace, canary_image)
        
        for stage_idx, (traffic_percent, duration, threshold) in enumerate(stages):
            logging.info(f"Stage {stage_idx + 1}: {traffic_percent}% traffic for {duration} minutes")
            
            # Update traffic split
            self._update_traffic_split(app_name, namespace, traffic_percent)
            
            # Monitor for specified duration
            success_rate = self._monitor_canary(app_name, namespace, duration)
            
            logging.info(f"Stage {stage_idx + 1} success rate: {success_rate:.2%}")
            
            if success_rate < threshold:
                logging.error(f"Success rate {success_rate:.2%} below threshold {threshold:.2%}")
                self._rollback_canary(app_name, namespace)
                return False
            
            logging.info(f"Stage {stage_idx + 1} completed successfully")
        
        # Promote canary to production
        self._promote_canary(app_name, namespace)
        logging.info(f"Canary deployment for {app_name} completed successfully")
        return True
    
    def _update_traffic_split(self, app_name, namespace, canary_percentage):
        """Update Istio VirtualService to split traffic"""
        virtual_service = {
            "apiVersion": "networking.istio.io/v1beta1",
            "kind": "VirtualService",
            "metadata": {"name": app_name, "namespace": namespace},
            "spec": {
                "hosts": [app_name],
                "http": [{
                    "route": [
                        {
                            "destination": {"host": app_name, "subset": "stable"},
                            "weight": 100 - canary_percentage
                        },
                        {
                            "destination": {"host": app_name, "subset": "canary"},
                            "weight": canary_percentage
                        }
                    ]
                }]
            }
        }
        
        self.k8s_custom.patch_namespaced_custom_object(
            group="networking.istio.io",
            version="v1beta1",
            namespace=namespace,
            plural="virtualservices",
            name=app_name,
            body=virtual_service
        )
    
    def _monitor_canary(self, app_name, namespace, duration_minutes):
        """Monitor success rate using Prometheus metrics"""
        end_time = time.time() + (duration_minutes * 60)
        
        success_rates = []
        
        while time.time() < end_time:
            try:
                # Query Prometheus for success rate
                query = f'''
                rate(http_requests_total{{
                    job="{app_name}",
                    namespace="{namespace}",
                    version="canary",
                    status=~"2.."
                }}[5m]) / 
                rate(http_requests_total{{
                    job="{app_name}",
                    namespace="{namespace}",
                    version="canary"
                }}[5m])
                '''
                
                response = requests.get(
                    'http://prometheus:9090/api/v1/query',
                    params={'query': query}
                )
                
                if response.status_code == 200:
                    data = response.json()
                    if data['data']['result']:
                        success_rate = float(data['data']['result'][0]['value'][1])
                        success_rates.append(success_rate)
                
                time.sleep(30)  # Check every 30 seconds
                
            except Exception as e:
                logging.error(f"Error monitoring canary: {e}")
        
        return sum(success_rates) / len(success_rates) if success_rates else 0
    
    def _rollback_canary(self, app_name, namespace):
        """Rollback canary deployment"""
        logging.info(f"Rolling back canary deployment for {app_name}")
        
        # Set traffic to 0% for canary
        self._update_traffic_split(app_name, namespace, 0)
        
        # Scale down canary deployment
        self.k8s_apps.patch_namespaced_deployment_scale(
            name=f"{app_name}-canary",
            namespace=namespace,
            body={"spec": {"replicas": 0}}
        )
    
    def _promote_canary(self, app_name, namespace):
        """Promote canary to production"""
        logging.info(f"Promoting canary for {app_name}")
        
        # Get canary image
        canary_deployment = self.k8s_apps.read_namespaced_deployment(
            name=f"{app_name}-canary",
            namespace=namespace
        )
        canary_image = canary_deployment.spec.template.spec.containers[0].image
        
        # Update stable deployment with canary image
        self.k8s_apps.patch_namespaced_deployment(
            name=f"{app_name}-stable",
            namespace=namespace,
            body={
                "spec": {
                    "template": {
                        "spec": {
                            "containers": [{
                                "name": app_name,
                                "image": canary_image
                            }]
                        }
                    }
                }
            }
        )
        
        # Wait for rollout
        time.sleep(60)
        
        # Set traffic to 100% stable
        self._update_traffic_split(app_name, namespace, 0)
        
        # Scale down canary
        self.k8s_apps.patch_namespaced_deployment_scale(
            name=f"{app_name}-canary",
            namespace=namespace,
            body={"spec": {"replicas": 0}}
        )

# Usage
if __name__ == "__main__":
    controller = CanaryController()
    
    # Progressive rollout stages: (traffic_percentage, duration_minutes, success_threshold)
    stages = [
        (5, 10, 0.99),    # 5% traffic for 10 minutes, 99% success rate required
        (25, 15, 0.98),   # 25% traffic for 15 minutes, 98% success rate required
        (50, 20, 0.97),   # 50% traffic for 20 minutes, 97% success rate required
        (100, 30, 0.95),  # 100% traffic for 30 minutes, 95% success rate required
    ]
    
    success = controller.deploy_canary(
        app_name="user-service",
        namespace="default",
        canary_image="user-service:v2.0.0",
        stages=stages
    )
```

---

## Monitoring & Observability

### Distributed Tracing

**OpenTelemetry Implementation**:
```python
from opentelemetry import trace
from opentelemetry.exporter.jaeger.thrift import JaegerExporter
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.instrumentation.requests import RequestsInstrumentor
from opentelemetry.instrumentation.flask import FlaskInstrumentor
from opentelemetry.propagate import extract
import requests
import time

# Initialize tracing
trace.set_tracer_provider(TracerProvider())
tracer = trace.get_tracer(__name__)

# Configure Jaeger exporter
jaeger_exporter = JaegerExporter(
    agent_host_name="jaeger",
    agent_port=6831,
)

span_processor = BatchSpanProcessor(jaeger_exporter)
trace.get_tracer_provider().add_span_processor(span_processor)

# Auto-instrument libraries
RequestsInstrumentor().instrument()
FlaskInstrumentor().instrument_app(app)

class OrderService:
    def __init__(self):
        self.tracer = trace.get_tracer(__name__)
    
    def create_order(self, customer_id: str, items: list) -> dict:
        with self.tracer.start_as_current_span("create_order") as span:
            span.set_attribute("customer_id", customer_id)
            span.set_attribute("item_count", len(items))
            
            # Validate customer
            customer = self._validate_customer(customer_id)
            
            # Calculate total
            total = self._calculate_total(items)
            span.set_attribute("order_total", total)
            
            # Process payment
            payment_result = self._process_payment(customer_id, total)
            
            if payment_result["success"]:
                # Create order record
                order = self._create_order_record(customer_id, items, total)
                
                # Update inventory
                self._update_inventory(items)
                
                # Send notifications
                self._send_notifications(customer, order)
                
                span.set_status(trace.Status(trace.StatusCode.OK))
                return order
            else:
                span.record_exception(Exception("Payment failed"))
                span.set_status(trace.Status(trace.StatusCode.ERROR, "Payment processing failed"))
                raise PaymentException("Payment failed")
    
    def _validate_customer(self, customer_id: str) -> dict:
        with self.tracer.start_as_current_span("validate_customer") as span:
            span.set_attribute("customer_id", customer_id)
            
            # Call customer service
            response = requests.get(
                f"http://customer-service/customers/{customer_id}",
                headers={"x-trace-id": span.get_span_context().trace_id}
            )
            
            if response.status_code == 200:
                customer = response.json()
                span.set_attribute("customer_status", customer.get("status", "unknown"))
                return customer
            else:
                span.record_exception(Exception(f"Customer not found: {customer_id}"))
                raise CustomerNotFoundException(customer_id)
    
    def _process_payment(self, customer_id: str, amount: float) -> dict:
        with self.tracer.start_as_current_span("process_payment") as span:
            span.set_attribute("customer_id", customer_id)
            span.set_attribute("amount", amount)
            
            # Add artificial delay to simulate processing
            time.sleep(0.1)
            
            payment_data = {
                "customer_id": customer_id,
                "amount": amount,
                "currency": "USD"
            }
            
            response = requests.post(
                "http://payment-service/payments",
                json=payment_data,
                timeout=5
            )
            
            result = response.json()
            span.set_attribute("payment_status", result.get("status", "unknown"))
            
            if result.get("success"):
                span.add_event("payment_processed", {
                    "payment_id": result["payment_id"],
                    "amount": amount
                })
            
            return result

# Custom span decorators
def trace_function(operation_name: str = None):
    def decorator(func):
        def wrapper(*args, **kwargs):
            name = operation_name or f"{func.__module__}.{func.__name__}"
            with tracer.start_as_current_span(name) as span:
                try:
                    result = func(*args, **kwargs)
                    span.set_status(trace.Status(trace.StatusCode.OK))
                    return result
                except Exception as e:
                    span.record_exception(e)
                    span.set_status(trace.Status(trace.StatusCode.ERROR, str(e)))
                    raise
        return wrapper
    return decorator

@trace_function("database_query")
def get_user_orders(user_id: str) -> list:
    # Database query implementation
    return database.query("SELECT * FROM orders WHERE user_id = ?", user_id)
```

**Jaeger Configuration**:
```yaml
# jaeger-deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: jaeger
spec:
  replicas: 1
  selector:
    matchLabels:
      app: jaeger
  template:
    metadata:
      labels:
        app: jaeger
    spec:
      containers:
      - name: jaeger
        image: jaegertracing/all-in-one:1.35
        ports:
        - containerPort: 16686  # UI
        - containerPort: 14268  # HTTP collector
        - containerPort: 6831   # UDP agent
        env:
        - name: COLLECTOR_ZIPKIN_HTTP_PORT
          value: "9411"
        - name: SPAN_STORAGE_TYPE
          value: elasticsearch
        - name: ES_SERVER_URLS
          value: http://elasticsearch:9200
        resources:
          requests:
            memory: "512Mi"
            cpu: "500m"
          limits:
            memory: "1Gi"
            cpu: "1000m"

---
apiVersion: v1
kind: Service
metadata:
  name: jaeger
spec:
  selector:
    app: jaeger
  ports:
  - name: ui
    port: 16686
    targetPort: 16686
  - name: collector-http
    port: 14268
    targetPort: 14268
  - name: agent-udp
    port: 6831
    targetPort: 6831
    protocol: UDP
```

### Comprehensive Metrics Collection

**Prometheus Metrics in Go**:
```go
package main

import (
    "net/http"
    "time"
    
    "github.com/prometheus/client_golang/prometheus"
    "github.com/prometheus/client_golang/prometheus/promauto"
    "github.com/prometheus/client_golang/prometheus/promhttp"
    "github.com/gin-gonic/gin"
)

var (
    // Counter metrics
    httpRequestsTotal = promauto.NewCounterVec(
        prometheus.CounterOpts{
            Name: "http_requests_total",
            Help: "Total number of HTTP requests",
        },
        []string{"method", "endpoint", "status_code"},
    )
    
    // Histogram metrics
    httpRequestDuration = promauto.NewHistogramVec(
        prometheus.HistogramOpts{
            Name:    "http_request_duration_seconds",
            Help:    "Duration of HTTP requests in seconds",
            Buckets: prometheus.DefBuckets,
        },
        []string{"method", "endpoint"},
    )
    
    // Gauge metrics
    activeConnections = promauto.NewGauge(
        prometheus.GaugeOpts{
            Name: "active_connections",
            Help: "Number of active connections",
        },
    )
    
    // Business metrics
    ordersCreatedTotal = promauto.NewCounterVec(
        prometheus.CounterOpts{
            Name: "orders_created_total",
            Help: "Total number of orders created",
        },
        []string{"status", "customer_type"},
    )
    
    orderValue = promauto.NewHistogramVec(
        prometheus.HistogramOpts{
            Name:    "order_value_dollars",
            Help:    "Value of orders in dollars",
            Buckets: []float64{10, 50, 100, 500, 1000, 5000, 10000},
        },
        []string{"customer_type"},
    )
    
    inventoryLevel = promauto.NewGaugeVec(
        prometheus.GaugeOpts{
            Name: "inventory_level",
            Help: "Current inventory level for products",
        },
        []string{"product_id", "warehouse"},
    )
)

// Middleware for HTTP metrics
func prometheusMiddleware() gin.HandlerFunc {
    return func(c *gin.Context) {
        start := time.Now()
        
        // Process request
        c.Next()
        
        // Record metrics
        duration := time.Since(start).Seconds()
        status := string(rune(c.Writer.Status()))
        
        httpRequestsTotal.WithLabelValues(
            c.Request.Method,
            c.FullPath(),
            status,
        ).Inc()
        
        httpRequestDuration.WithLabelValues(
            c.Request.Method,
            c.FullPath(),
        ).Observe(duration)
    }
}

// Business logic with metrics
func createOrder(c *gin.Context) {
    var orderRequest OrderRequest
    if err := c.ShouldBindJSON(&orderRequest); err != nil {
        c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
        return
    }
    
    // Create order
    order, err := orderService.CreateOrder(orderRequest)
    if err != nil {
        ordersCreatedTotal.WithLabelValues("failed", "unknown").Inc()
        c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to create order"})
        return
    }
    
    // Record business metrics
    customerType := determineCustomerType(order.CustomerID)
    ordersCreatedTotal.WithLabelValues("success", customerType).Inc()
    orderValue.WithLabelValues(customerType).Observe(order.Total)
    
    // Update inventory metrics
    for _, item := range order.Items {
        currentLevel := inventoryService.GetLevel(item.ProductID)
        inventoryLevel.WithLabelValues(item.ProductID, "warehouse-1").Set(float64(currentLevel))
    }
    
    c.JSON(http.StatusCreated, order)
}

// Custom collector for complex metrics
type DatabaseCollector struct {
    connectionPoolSize *prometheus.Desc
    queryDuration     *prometheus.Desc
    db                *sql.DB
}

func NewDatabaseCollector(db *sql.DB) *DatabaseCollector {
    return &DatabaseCollector{
        connectionPoolSize: prometheus.NewDesc(
            "database_connection_pool_size",
            "Current size of database connection pool",
            nil, nil,
        ),
        queryDuration: prometheus.NewDesc(
            "database_query_duration_seconds",
            "Duration of database queries",
            []string{"query_type"}, nil,
        ),
        db: db,
    }
}

func (collector *DatabaseCollector) Describe(ch chan<- *prometheus.Desc) {
    ch <- collector.connectionPoolSize
    ch <- collector.queryDuration
}

func (collector *DatabaseCollector) Collect(ch chan<- prometheus.Metric) {
    stats := collector.db.Stats()
    
    ch <- prometheus.MustNewConstMetric(
        collector.connectionPoolSize,
        prometheus.GaugeValue,
        float64(stats.OpenConnections),
    )
    
    // Collect query durations from application metrics
    selectDuration := getAverageQueryDuration("SELECT")
    insertDuration := getAverageQueryDuration("INSERT")
    updateDuration := getAverageQueryDuration("UPDATE")
    
    ch <- prometheus.MustNewConstMetric(
        collector.queryDuration,
        prometheus.GaugeValue,
        selectDuration,
        "SELECT",
    )
    
    ch <- prometheus.MustNewConstMetric(
        collector.queryDuration,
        prometheus.GaugeValue,
        insertDuration,
        "INSERT",
    )
    
    ch <- prometheus.MustNewConstMetric(
        collector.queryDuration,
        prometheus.GaugeValue,
        updateDuration,
        "UPDATE",
    )
}

func main() {
    // Register custom collector
    dbCollector := NewDatabaseCollector(database)
    prometheus.MustRegister(dbCollector)
    
    router := gin.Default()
    router.Use(prometheusMiddleware())
    
    // Business endpoints
    router.POST("/orders", createOrder)
    router.GET("/orders/:id", getOrder)
    
    // Metrics endpoint
    router.GET("/metrics", gin.WrapH(promhttp.Handler()))
    
    // Health check endpoint with detailed status
    router.GET("/health", func(c *gin.Context) {
        health := checkSystemHealth()
        if health.Overall == "healthy" {
            c.JSON(http.StatusOK, health)
        } else {
            c.JSON(http.StatusServiceUnavailable, health)
        }
    })
    
    router.Run(":8080")
}

type HealthStatus struct {
    Overall    string                 `json:"overall"`
    Components map[string]interface{} `json:"components"`
    Timestamp  time.Time             `json:"timestamp"`
}

func checkSystemHealth() HealthStatus {
    health := HealthStatus{
        Overall:    "healthy",
        Components: make(map[string]interface{}),
        Timestamp:  time.Now(),
    }
    
    // Check database
    if err := database.Ping(); err != nil {
        health.Overall = "unhealthy"
        health.Components["database"] = map[string]interface{}{
            "status": "down",
            "error":  err.Error(),
        }
    } else {
        stats := database.Stats()
        health.Components["database"] = map[string]interface{}{
            "status":           "up",
            "open_connections": stats.OpenConnections,
            "in_use":          stats.InUse,
            "idle":            stats.Idle,
        }
    }
    
    // Check external services
    for serviceName, serviceURL := range externalServices {
        if err := pingService(serviceURL); err != nil {
            health.Overall = "degraded"
            health.Components[serviceName] = map[string]interface{}{
                "status": "down",
                "error":  err.Error(),
            }
        } else {
            health.Components[serviceName] = map[string]interface{}{
                "status": "up",
            }
        }
    }
    
    return health
}
```

---

*Comprehensive microservices architecture guide covering enterprise-scale patterns, implementation examples, and operational best practices. Based on real-world production systems and industry standards.*