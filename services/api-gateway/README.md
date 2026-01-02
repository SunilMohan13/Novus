# API Gateway Service - Complete Documentation

## Service Overview

The API Gateway is the central entry point for all client requests in the Novus RAG system. It acts as a unified interface that handles authentication, authorization, request routing, and service orchestration.

### Main Responsibilities
- **Authentication & Authorization**: JWT-based user authentication and token validation
- **Request Routing**: Intelligent routing to appropriate backend microservices  
- **Service Orchestration**: Coordinating requests across multiple services
- **User Management**: User registration, login, and session management
- **Query History**: Tracking and storing user query history
- **Data Source Management**: Providing unified access to vector and graph databases

### Problem It Solves
In a microservices architecture, having multiple services exposed directly to clients creates complexity. The API Gateway solves this by providing a single entry point, centralizing authentication, and abstracting backend service complexity.

## Architecture and Design

### Architecture Style
- **Microservice Gateway Pattern**: Acts as a facade for backend microservices
- **RESTful API**: HTTP-based API with JSON payloads
- **Event-Driven Components**: Asynchronous operations for non-blocking request handling
- **Proxy Pattern**: Forwards requests to appropriate backend services

### Key Components

#### 1. Authentication Module (`security.py`)
- JWT token creation and validation
- Password hashing and verification
- User session management

#### 2. Main Application (`main.py`)
- FastAPI application setup and configuration
- Route definitions and request handlers
- Middleware configuration (CORS, metrics, logging)

#### 3. Configuration Management (`settings.py`)
- Environment-based configuration
- Service URL management
- Database connection settings

### Technologies Used
- **FastAPI**: Modern web framework for building APIs
- **JWT**: Stateless authentication
- **MongoDB**: User data and query history storage
- **HTTPX**: Async HTTP client for service communication
- **Prometheus**: Metrics collection and monitoring

## API Endpoints

### Authentication Endpoints
- `POST /auth/register` - User registration
- `POST /auth/login` - User authentication

### Proxy Endpoints
- `POST /upload` - File upload proxy to upload service
- `POST /query` - Query proxy to query service  
- `POST /query/stream` - Streaming query with Server-Sent Events

### Information Endpoints
- `GET /datasources` - Get information about vector and graph databases
- `GET /history` - Get user query history
- `GET /health` - Service health check
- `GET /metrics` - Prometheus metrics

## Setup Instructions

### Environment Variables Required
```bash
# Service URLs
UPLOAD_SERVICE_URL=http://upload-service:8001
QUERY_SERVICE_URL=http://query-service:8002

# Database Configuration
MONGO_URI=mongodb://novus:novus@mongo:27017/novus?authSource=admin
WEAVIATE_URL=http://weaviate:8080
ARANGO_URL=http://arangodb:8529

# JWT Configuration
JWT_SECRET=your-super-secret-jwt-key
JWT_EXPIRES_MINUTES=60

# Security
ENABLE_CORS=true
```

### Local Development
1. Install dependencies: `pip install -r requirements.txt`
2. Set up environment variables in `.env` file
3. Run: `uvicorn app.main:app --reload --port 8000`

### Docker
```bash
docker build -t novus-api-gateway .
docker run -d --env-file .env -p 8000:8000 novus-api-gateway
```

## Security Features

- **JWT Authentication**: Secure token-based authentication
- **Password Hashing**: Bcrypt for secure password storage
- **CORS Protection**: Configurable cross-origin request policies
- **Input Validation**: Pydantic models for request validation
- **Error Handling**: Secure error responses without sensitive data exposure

## Performance Considerations

- **Async Operations**: Non-blocking I/O for high concurrency
- **Connection Pooling**: Efficient database connections
- **Metrics Collection**: Comprehensive monitoring with Prometheus
- **Stateless Design**: Easy horizontal scaling

## Future Enhancements

- Rate limiting implementation
- OAuth2 provider integration
- Advanced caching with Redis
- Circuit breaker pattern for service resilience