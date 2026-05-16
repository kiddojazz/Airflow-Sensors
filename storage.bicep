// Parameters passed from the main deployment
param storageAccountName string
param location string

// Definition for Azure Data Lake Storage Gen2
// Kind must be StorageV2 and isHnsEnabled must be true
resource sa 'Microsoft.Storage/storageAccounts@2023-01-01' = {
  name: storageAccountName
  location: location
  sku: {
    name: 'Standard_LRS' // Local Redundant Storage
  }
  kind: 'StorageV2'
  properties: {
    isHnsEnabled: true // Hierarchical Namespace enables Data Lake Gen2 features
    accessTier: 'Hot'
    allowBlobPublicAccess: false
    minimumTlsVersion: 'TLS1_2'
    supportsHttpsTrafficOnly: true
  }
}

// Output the primary endpoint for the Data Lake
output storageEndpoint string = sa.properties.primaryEndpoints.dfs
