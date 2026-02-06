# Apache Camel Workflow Engine

This is the Apache Camel integration for executing workflows built in the frontend.

## Setup

1. Install Java 17 or higher
2. Install Maven 3.6+
3. Build the project:
   ```bash
   mvn clean install
   ```

4. Run the application:
   ```bash
   mvn spring-boot:run
   ```

The Camel REST API will be available at `http://localhost:8080/camel/workflow/execute`

## API Endpoint

### POST /camel/workflow/execute

Execute a workflow built from the frontend.

**Request Body:**
```json
{
  "workflowId": "workflow-123",
  "supplierId": "12345",
  "oauthConfig": {
    "grantType": "client_credentials",
    "clientId": "7943f03b27c257b4b91738da3ae83bd4",
    "clientSecret": "0f993925b0211905a9bc6a8960b79ff20ecf0a97b14258ee67ae52328e1c0d44",
    "accessTokenUrl": "https://cognivitilabs-demo.coupacloud.com/oauth2/token",
    "instanceUrl": "https://cognivitilabs-demo.coupacloud.com",
    "scope": "core.common.read core.common.write..."
  },
  "outputFormat": "both",
  "transformationRules": {}
}
```

**Response:**
```json
{
  "status": "completed",
  "message": "Workflow executed successfully",
  "data": { ... }
}
```

## Workflow Steps

1. **OAuth Token Generation** - Generates OAuth 2.0 access token
2. **SIM API Call** - Fetches supplier data from Coupa
3. **Data Transformation** - Transforms the supplier data
4. **Output Generation** - Generates CSV and/or XML output

