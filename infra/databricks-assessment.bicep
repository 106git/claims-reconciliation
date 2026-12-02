// Review/compile only. Dedicated Meridian resources; never reference ORATS.
targetScope = 'resourceGroup'
param location string = 'australiaeast'
param workspaceName string = 'dbw-meridian-assessment-aue'
param managedResourceGroupName string = 'rg-meridian-databricks-managed-aue'
param storageName string = 'stmeridian${uniqueString(resourceGroup().id)}'
@description('Optional existing delegation role-assignment name when importing a prior deployment.')
param delegationAssignmentName string = ''
var tags = { Project: 'Meridian', Purpose: 'SyntheticPortfolioAssessment' }

resource publicIp 'Microsoft.Network/publicIPAddresses@2024-05-01' = {
  name: 'pip-meridian-egress-aue'
  location: location
  tags: tags
  sku: { name: 'Standard' }
  properties: { publicIPAllocationMethod: 'Static', publicIPAddressVersion: 'IPv4' }
}
resource nat 'Microsoft.Network/natGateways@2024-05-01' = {
  name: 'nat-meridian-assessment-aue'
  location: location
  tags: tags
  sku: { name: 'Standard' }
  properties: { idleTimeoutInMinutes: 4, publicIpAddresses: [{ id: publicIp.id }] }
}
resource nsg 'Microsoft.Network/networkSecurityGroups@2024-05-01' = {
  name: 'nsg-meridian-databricks-aue'
  location: location
  tags: tags
  // Databricks adds its required service rules on workspace creation.
  properties: { securityRules: [] }
}
resource vnet 'Microsoft.Network/virtualNetworks@2024-05-01' = {
  name: 'vnet-meridian-assessment-aue'
  location: location
  tags: tags
  properties: {
    addressSpace: { addressPrefixes: ['10.84.0.0/20'] }
    subnets: [for subnet in [{ name: 'host', cidr: '10.84.0.0/24' }, { name: 'container', cidr: '10.84.1.0/24' }]: {
      name: subnet.name
      properties: {
        addressPrefix: subnet.cidr
        networkSecurityGroup: { id: nsg.id }
        natGateway: { id: nat.id }
        delegations: [{ name: 'databricks', properties: { serviceName: 'Microsoft.Databricks/workspaces' } }]
      }
    }]
  }
}
resource workspace 'Microsoft.Databricks/workspaces@2024-05-01' = {
  name: workspaceName
  location: location
  tags: tags
  sku: { name: 'premium' }
  properties: {
    managedResourceGroupId: subscriptionResourceId('Microsoft.Resources/resourceGroups', managedResourceGroupName)
    publicNetworkAccess: 'Enabled' // Entra-authenticated control plane; no private-endpoint claim.
    requiredNsgRules: 'AllRules'
    parameters: {
      enableNoPublicIp: { value: true }
      customVirtualNetworkId: { value: vnet.id }
      customPublicSubnetName: { value: 'host' }
      customPrivateSubnetName: { value: 'container' }
    }
  }
}
resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageName
  location: location
  tags: tags
  kind: 'StorageV2'
  sku: { name: 'Standard_LRS' }
  properties: {
    isHnsEnabled: true
    minimumTlsVersion: 'TLS1_2'
    supportsHttpsTrafficOnly: true
    allowBlobPublicAccess: false
    allowSharedKeyAccess: false
    publicNetworkAccess: 'Enabled' // Identity authorization; synthetic data only.
  }
}
resource blob 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: storage
  name: 'default'
  properties: {
    deleteRetentionPolicy: { enabled: true, days: 7 }
    containerDeleteRetentionPolicy: { enabled: true, days: 7 }
  }
}
resource container 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = {
  parent: blob
  name: 'meridian'
  properties: { publicAccess: 'None' }
}
resource connector 'Microsoft.Databricks/accessConnectors@2023-05-01' = {
  name: 'ac-meridian-assessment-aue'
  location: location
  tags: tags
  identity: { type: 'SystemAssigned' }
  properties: {}
}
resource access 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(container.id, connector.id, 'blob-data-contributor')
  scope: container
  properties: {
    principalId: connector.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', 'ba92f5b4-2d11-453d-a403-e96b0029c9fe')
  }
}
// Container data access also requires account-level key issuance for UC Spark credentials.
// This role has no dataActions; direct data access remains restricted to the container.
resource delegation 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: empty(delegationAssignmentName) ? guid(storage.id, connector.id, 'blob-delegator') : delegationAssignmentName
  scope: storage
  properties: {
    principalId: connector.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', 'db58b8e5-c6ad-4a2a-8342-4190687cbf4a')
  }
}
output workspaceResourceId string = workspace.id
output connectorResourceId string = connector.id
output storageRoot string = 'abfss://meridian@${storage.name}.dfs.core.windows.net/'
output workspaceUrl string = workspace.properties.workspaceUrl
