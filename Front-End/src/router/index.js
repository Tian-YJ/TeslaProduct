import { Navigate, Route, Routes } from 'react-router-dom';
import { MyRequests } from '../business/access/MyRequests/index.js';
import { RequestAccess } from '../business/access/RequestAccess/index.js';
import { Reviews } from '../business/access/Reviews/index.js';
import { Management } from '../business/management/Management/index.js';
import { ProductCatalog } from '../business/products/ProductCatalog/index.js';
import { ProductDashboard } from '../business/products/ProductDashboard/index.js';
import { RunEvidence } from '../business/products/RunEvidence/index.js';
import { Applications } from '../business/workspace/Applications/index.js';
import { RunBrowser } from '../business/workspace/RunBrowser/index.js';
import { OperationsDashboard, OperationsDirectory, WeeklyDashboard, WeeklyProduct, WeeklyProductAccess } from '../business/workspace/WeeklyWorkspace/index.js';
import { productCatalogPath, productReportsRoot } from './productRoutes.js';

export function PortalRoutes({ session }) {
  return <Routes>
    <Route path={productCatalogPath}>
      <Route index element={<ProductCatalog session={session}/>}/>
      <Route path=":product">
        <Route index element={<ProductDashboard session={session}/>}/>
        <Route path="runs/:runUid" element={<RunEvidence session={session}/>}/>
      </Route>
    </Route>
    <Route path="/workspace/dashboard" element={<WeeklyDashboard session={session}/>}/>
    <Route path={productReportsRoot}>
      <Route path=":product" element={<WeeklyProductAccess session={session}/>}>
        <Route index element={<WeeklyProduct session={session}/>}/>
        <Route path=":period" element={<WeeklyProduct session={session}/>}/>
      </Route>
    </Route>
    <Route path="/workspace/operations" element={<OperationsDirectory session={session}/>}/>
    <Route path="/workspace/operations/dashboard" element={<OperationsDashboard session={session}/>}/>
    <Route path="/workspace/applications" element={<Applications/>}/>
    <Route path="/workspace/request" element={<RequestAccess session={session}/>}/>
    <Route path="/workspace/requests" element={<MyRequests/>}/>
    <Route path="/workspace/runs" element={<RunBrowser session={session}/>}/>
    <Route path="/workspace/reviews" element={<Reviews session={session}/>}/>
    <Route path="/workspace/manage/:page" element={<Management session={session}/>}/>
    <Route path="*" element={<Navigate replace to={session.weeklyProducts?.length ? "/workspace/dashboard" : session.canViewOperations ? "/workspace/operations" : "/products"}/>}/>
  </Routes>;
}
