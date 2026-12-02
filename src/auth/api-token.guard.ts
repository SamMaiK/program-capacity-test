import { Inject, Injectable, CanActivate, ExecutionContext, UnauthorizedException } from '@nestjs/common';
import { timingSafeEqual } from 'node:crypto';

export const API_TOKEN = Symbol('API_TOKEN');

@Injectable()
export class ApiTokenGuard implements CanActivate {
  constructor(@Inject(API_TOKEN) private readonly configuredToken: string) {}

  canActivate(context: ExecutionContext): boolean {
    const http = context.switchToHttp();
    const request = http.getRequest<{ headers: { authorization?: string } }>();
    const authorization = request.headers.authorization;
    const match = authorization?.match(/^Bearer (.+)$/i);

    if (!match || !this.tokensMatch(match[1])) {
      http.getResponse<{ setHeader(name: string, value: string): void }>()
        .setHeader('WWW-Authenticate', 'Bearer');
      throw new UnauthorizedException();
    }

    return true;
  }

  private tokensMatch(candidate: string): boolean {
    const expectedBuffer = Buffer.from(this.configuredToken, 'utf8');
    const candidateBuffer = Buffer.from(candidate, 'utf8');

    return expectedBuffer.length === candidateBuffer.length && timingSafeEqual(expectedBuffer, candidateBuffer);
  }
}
