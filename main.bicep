targetScope = 'subscription'

// Parameters for the deployment
param resourceGroupName string = 'rg-datalake-test-uksouth'
param location string = 'uksouth'
// Storage account names must be globally unique and 3-24 characters long (lowercase letters and numbers only)
param storageAccountName string = 'stdltest${uniqueString(subscription().id)}'

// Provision the Azure Resource Group in UK South
resource rg 'Microsoft.Resources/resourceGroups@2023-07-01' = {
  name: resourceGroupName
  location: location
}

// Deploy the Data Lake Gen2 storage account using a module
// This is necessary because the main file is at subscription scope
module storage './storage.bicep' = {
  name: 'datalakeStorageDeployment'
  scope: rg
  params: {
    storageAccountName: storageAccountName
    location: location
  }
}

// Output the storage account name for reference
output storageAccountName string = storageAccountName
