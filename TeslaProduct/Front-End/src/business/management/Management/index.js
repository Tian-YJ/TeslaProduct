import { useParams } from 'react-router-dom';
import { ApplicationSettings } from '../ApplicationSettings/index.js';
import { AuditLog } from '../AuditLog/index.js';
import { GrantAccess } from '../GrantAccess/index.js';
import { ProductDirectory } from '../ProductDirectory/index.js';
import { RoleTemplates } from '../RoleTemplates/index.js';
import { Users } from '../Users/index.js';
import { Notice } from '../../../common/components/Notice/index.js';

export function Management({ session }) {
  const { page } = useParams();
  if (!session.canManage) return <Notice error>This workspace requires platform administration permission.</Notice>;
  switch (page) {
    case 'products': return <ProductDirectory/>;
    case 'users': return <Users session={session}/>;
    case 'grants': return <GrantAccess session={session}/>;
    case 'roles': return <RoleTemplates/>;
    case 'applications': return <ApplicationSettings/>;
    case 'audit': return <AuditLog/>;
    default: return <Notice error>Management page not found.</Notice>;
  }
}
